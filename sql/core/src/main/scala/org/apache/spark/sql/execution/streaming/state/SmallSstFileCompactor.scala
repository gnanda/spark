/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.spark.sql.execution.streaming.state

import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

import org.rocksdb.{CompactionOptions, RocksDB => NativeRocksDB, SstFileMetaData}

import org.apache.spark.internal.{Logging, LogKeys}
import org.apache.spark.util.Utils

/** Compacts runs of adjacent small SST files of a [[RocksDB]] state store. */
private[state] class SmallSstFileCompactor(conf: RocksDBConf, loggingId: String)
  extends Logging {
  import SmallSstFileCompactor._

  private val compactionOptions = new CompactionOptions()

  /**
   * If enabled, compacts the first run of small SST files once a level has
   * `compactSmallFilesThreshold` small files in runs.
   */
  def compactSmallFiles(db: NativeRocksDB, version: Long): Unit = {
    if (!conf.compactSmallFilesEnabled) return
    val compactableLevel = try {
      findCompactableLevel(db)
    } catch {
      case NonFatal(e) =>
        logWarning(log"Failed to list the SST files to compact for version " +
          log"${MDC(LogKeys.VERSION_NUM, version)}", e)
        None
    }
    val maxBytes = conf.compactSmallFilesMaxSizeMBPerSnapshot * 1024 * 1024
    compactableLevel
      .map { case (level, runs, count) =>
        (level, firstFilesUpToBytes(runs.head, maxBytes), count)
      }
      // Compacting a single file rewrites it without reducing the file count.
      .filter { case (_, files, _) => files.size >= 2 }
      .foreach { case (level, files, count) =>
        try {
          compact(db, version, level, files, count)
        } catch {
          // The snapshot is valid without compaction.
          case NonFatal(e) =>
            logWarning(log"Failed to compact ${MDC(LogKeys.NUM_FILES, files.size)} small SST " +
              log"files of level ${MDC(LogKeys.INDEX, level)} for version " +
              log"${MDC(LogKeys.VERSION_NUM, version)}", e)
        }
      }
  }

  /** Closes the native resources this compactor holds. */
  def close(): Unit = compactionOptions.close()

  override protected def logName: String = s"${super.logName} $loggingId"

  /** The first qualifying level below level 0, its runs, and the count of files in those runs. */
  private def findCompactableLevel(
      db: NativeRocksDB): Option[(Int, Seq[Seq[SstFileMetaData]], Int)] = {
    val threshold = conf.compactSmallFilesThreshold
    // A level can't have more small files than total files, and its file count is much cheaper
    // to read than its file list.
    val levelsWithEnoughFiles = (1 until db.numberLevels()).filter { level =>
      db.getProperty(s"rocksdb.num-files-at-level$level").toInt >= threshold
    }.toSet
    if (levelsWithEnoughFiles.isEmpty) return None

    db.getColumnFamilyMetaData().levels().asScala.iterator
      .filter(levelMeta => levelsWithEnoughFiles.contains(levelMeta.level()))
      .map { levelMeta =>
        val runs = compactableRuns(levelMeta.files().asScala.toSeq)
        (levelMeta.level(), runs, runs.map(_.size).sum)
      }
      .find { case (_, runs, count) => runs.nonEmpty && count >= threshold }
  }

  private def compact(
      db: NativeRocksDB,
      version: Long,
      level: Int,
      files: Seq[SstFileMetaData],
      count: Int): Unit = {
    logInfo(log"Compacting ${MDC(LogKeys.NUM_FILES, files.size)} small SST files of level " +
      log"${MDC(LogKeys.INDEX, level)} for version ${MDC(LogKeys.VERSION_NUM, version)}: " +
      log"the level has ${MDC(LogKeys.COUNT, count)} small SST files in runs, and the " +
      log"threshold is ${MDC(LogKeys.THRESHOLD, conf.compactSmallFilesThreshold)}")
    val (outputFiles, timeTakenMs) = Utils.timeTakenMs {
      // Uses the default output path (-1) and doesn't collect compaction job info (null).
      db.compactFiles(compactionOptions, files.map(_.fileName()).asJava, level, -1, null)
    }
    logInfo(log"Compacted ${MDC(LogKeys.NUM_FILES, files.size)} small SST files " +
      log"(${MDC(LogKeys.NUM_BYTES, files.map(_.size()).sum)} bytes) of level " +
      log"${MDC(LogKeys.INDEX, level)} into " +
      log"${MDC(LogKeys.FILE_NAME, outputFiles.asScala.mkString(", "))} in " +
      log"${MDC(LogKeys.TIME_UNITS, timeTakenMs)} ms for version " +
      log"${MDC(LogKeys.VERSION_NUM, version)}")
  }
}

private[state] object SmallSstFileCompactor {
  /** SST files smaller than this can be compacted. The 2 MB minimum byte cap is twice this. */
  val SMALL_SST_FILE_BYTES: Long = 1024L * 1024

  /**
   * The runs of two or more adjacent small SST files in `files`, one level's files in key order,
   * leaving out files that another compaction is using. Only adjacent files can be compacted
   * together, because compactFiles also rewrites every file of the level between its inputs.
   */
  def compactableRuns(files: Seq[SstFileMetaData]): Seq[Seq[SstFileMetaData]] = {
    files.foldLeft(Vector(Vector.empty[SstFileMetaData])) { (runs, file) =>
      if (file.size() < SMALL_SST_FILE_BYTES && !file.beingCompacted()) {
        runs.updated(runs.size - 1, runs.last :+ file)
      } else {
        runs :+ Vector.empty
      }
    }.filter(_.size >= 2)
  }

  /** The first files of `run` whose sizes add up to at most `maxBytes`. */
  def firstFilesUpToBytes(run: Seq[SstFileMetaData], maxBytes: Long): Seq[SstFileMetaData] = {
    val bytesUpToEachFile = run.scanLeft(0L)(_ + _.size()).tail
    run.zip(bytesUpToEachFile)
      .takeWhile { case (_, bytes) => bytes <= maxBytes }
      .map { case (file, _) => file }
  }
}
