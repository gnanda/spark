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

import java.io.File

import scala.language.implicitConversions
import scala.util.Random

import org.apache.logging.log4j.Level
import org.scalatest.time.SpanSugar._

import org.apache.spark.sql.execution.streaming.state.RocksDBConf.ROCKSDB_SQL_CONF_NAME_PREFIX
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.tags.ExtendedSQLTest
import org.apache.spark.util.Utils

/**
 * Tests compacting the small SST files of a [[RocksDB]] state store. Tests that create a snapshot
 * on every commit compact the same way with and without changelog checkpointing, so they run with
 * changelog checkpointing only.
 */
@ExtendedSQLTest
class RocksDBSmallSstFileCompactionSuite extends AlsoTestWithRocksDBFeatures
  with SharedSparkSession {

  import SmallSstFileCompactor.SMALL_SST_FILE_BYTES

  implicit def toArray(str: String): Array[Byte] = if (str != null) str.getBytes else null

  implicit def toStr(bytes: Array[Byte]): String = if (bytes != null) new String(bytes) else null

  /**
   * The session's RocksDB conf with the given compaction settings. With `snapshotOnEveryCommit`,
   * every commit creates a snapshot and compactOnCommit moves its flushed file out of level 0.
   */
  private def rocksDBConf(
      enabled: Boolean,
      threshold: Int,
      snapshotOnEveryCommit: Boolean = true): RocksDBConf = {
    val sqlConf = SQLConf.get.clone()
    sqlConf.setConfString(s"$ROCKSDB_SQL_CONF_NAME_PREFIX.compactSmallFiles.enabled",
      enabled.toString)
    sqlConf.setConfString(s"$ROCKSDB_SQL_CONF_NAME_PREFIX.compactSmallFiles.threshold",
      threshold.toString)
    val conf = RocksDBConf(StateStoreConf(sqlConf))
    if (snapshotOnEveryCommit) conf.copy(minDeltasForSnapshot = 1, compactOnCommit = true) else conf
  }

  private def newRemoteDir(): String = {
    val remoteDir = Utils.createTempDir().toString
    new File(remoteDir).delete() // to make sure that the directory gets created
    remoteDir
  }

  private def withDB[T](
      remoteDir: String,
      conf: RocksDBConf,
      version: Long = 0,
      checkpointId: Option[String] = None,
      enableStateStoreCheckpointIds: Boolean = false,
      dynamicLevelSizes: Boolean = false)(
      func: RocksDB => T): T = {
    val db = new RocksDB(
      remoteDir,
      conf = conf,
      localRootDir = Utils.createTempDir(),
      loggingId = s"[Thread-${Thread.currentThread.threadId}]",
      enableStateStoreCheckpointIds = enableStateStoreCheckpointIds)
    try {
      if (dynamicLevelSizes) db.rocksDbOptions.setLevelCompactionDynamicLevelBytes(true)
      db.load(version, checkpointId)
      func(db)
    } finally {
      db.close()
    }
  }

  private def keyOf(version: Int): String = f"key-$version%08d"

  private def valueOf(version: Int): String = s"value-$version"

  private val largeValueBytes = SMALL_SST_FILE_BYTES.toInt + 100 * 1024

  /**
   * Commits each version in `versions` with one key, and returns the checkpoint ID of the last
   * commit. The value is `valueBytes` random bytes if given, and `valueOf(version)` otherwise.
   */
  private def commitVersions(
      db: RocksDB,
      versions: Seq[Int],
      valueBytes: Option[Int] = None,
      checkpointId: Option[String] = None): Option[String] = {
    versions.foldLeft(checkpointId) { (lastCheckpointId, version) =>
      val value = valueBytes.map { numBytes =>
        val bytes = new Array[Byte](numBytes)
        Random.nextBytes(bytes)
        bytes
      }.getOrElse(toArray(valueOf(version)))
      db.load(version, lastCheckpointId)
      db.put(keyOf(version), value)
      val (_, checkpointInfo) = db.commit()
      checkpointInfo.stateStoreCkptId
    }
  }

  /** The "Compacting ..." messages of the compactions that `appender` saw start. */
  private def compactionsStarted(appender: LogAppender): Seq[String] = {
    appender.loggingEvents.toSeq
      .map(_.getMessage.getFormattedMessage)
      .filter(message =>
        message.startsWith("Compacting ") && message.contains("small SST files of level"))
  }

  private def numFilesAtLevel(db: RocksDB, level: Int): Int =
    db.getDBProperty(s"rocksdb.num-files-at-level$level").toInt

  // RocksDB's default number of levels, which the store doesn't change.
  private val numLevels = 7

  /** Files below level 0, all in one level when compactOnCommit moves them there. */
  private def numFilesBelowLevel0(db: RocksDB): Int =
    (1 until numLevels).map(numFilesAtLevel(db, _)).sum

  /** The one level below level 0 that holds files. */
  private def levelWithFiles(db: RocksDB): Int =
    (1 until numLevels).filter(numFilesAtLevel(db, _) > 0).toList match {
      case level :: Nil => level
      case levels => fail(s"Expected one level below level 0 with files, got $levels")
    }

  /** Reloads `version` and checks that it holds the key and value of each of `committed`. */
  private def assertReloadedStoreHolds(
      remoteDir: String,
      conf: RocksDBConf,
      version: Int,
      committed: Seq[Int],
      checkpointId: Option[String] = None,
      enableStateStoreCheckpointIds: Boolean = false): Unit = {
    withDB(remoteDir, conf, version, checkpointId, enableStateStoreCheckpointIds) { db =>
      committed.foreach { committedVersion =>
        assert(toStr(db.get(keyOf(committedVersion))) === valueOf(committedVersion))
      }
    }
  }

  Seq(
    ("compact the small SST files of keys that only increase", true, 4),
    ("keep the small SST files of keys that only increase when disabled", false, 64)
  ).foreach { case (behavior, enabled, expectedNumFiles) =>
    testWithChangelogCheckpointingEnabled(s"snapshots $behavior") {
      val conf = rocksDBConf(enabled, threshold = 16)
      val remoteDir = newRemoteDir()
      withDB(remoteDir, conf) { db =>
        commitVersions(db, 0 until 64)
        db.doMaintenance()
        // Off: one file per version. On: the 16 files are compacted into one each time their level
        // reaches 16, at versions 16, 31, 46 and 61, so 3 more files follow the last compaction.
        assert(numFilesBelowLevel0(db) === expectedNumFiles)
      }
      assertReloadedStoreHolds(remoteDir, conf, version = 64, committed = 0 until 64)
    }
  }

  testWithChangelogCheckpointingEnabled(
      "the snapshot that compacts small SST files holds the compacted file") {
    val conf = rocksDBConf(enabled = true, threshold = 16)
    val remoteDir = newRemoteDir()
    withDB(remoteDir, conf) { db =>
      // Version 16 is the first to have 16 small files below level 0, so its snapshot compacts
      // them.
      commitVersions(db, 0 until 16)
      db.doMaintenance()
    }
    withDB(remoteDir, conf, version = 16) { db =>
      assert(numFilesBelowLevel0(db) === 1)
    }
  }

  testWithChangelogCheckpointingEnabled(
      "snapshots compact the small SST files of keys that only increase, with checkpoint IDs") {
    val conf = rocksDBConf(enabled = true, threshold = 16)
    val remoteDir = newRemoteDir()
    val checkpointId = withDB(remoteDir, conf, enableStateStoreCheckpointIds = true) { db =>
      val lastCheckpointId = commitVersions(db, 0 until 64)
      db.doMaintenance()
      assert(numFilesBelowLevel0(db) === 4)
      lastCheckpointId
    }
    assert(checkpointId.isDefined)
    assertReloadedStoreHolds(remoteDir, conf, version = 64, committed = 0 until 64, checkpointId,
      enableStateStoreCheckpointIds = true)
  }

  testWithChangelogCheckpointingEnabled(
      "snapshots compact the small SST files of the last level with dynamic level sizes") {
    val conf = rocksDBConf(enabled = true, threshold = 16)
    val remoteDir = newRemoteDir()
    withDB(remoteDir, conf, dynamicLevelSizes = true) { db =>
      commitVersions(db, 0 until 64)
      db.doMaintenance()
      assert(numFilesAtLevel(db, 1) === 0)
      assert(numFilesAtLevel(db, numLevels - 1) === 4)
    }
    assertReloadedStoreHolds(remoteDir, conf, version = 64, committed = 0 until 64)
  }

  Seq(
    // At least one compaction combines 16 files, leaving at most 64 - 16 + 1 files.
    ("compact the small SST files of keys that only increase", true, 1 to 49),
    ("keep the small SST files of keys that only increase when disabled", false, 64 to 64)
  ).foreach { case (behavior, enabled, expectedNumFiles) =>
    test(s"with the default RocksDB settings, snapshots $behavior") {
      // Background compaction, not compactOnCommit, moves the flushed files out of level 0.
      val conf = rocksDBConf(enabled, threshold = 16, snapshotOnEveryCommit = false)
      assert(!conf.compactOnCommit)
      // Only a snapshot flushes, and with changelog checkpointing it comes every
      // minDeltasForSnapshot versions, so this makes 64 snapshots either way.
      val numVersions =
        64 * (if (conf.enableChangelogCheckpointing) conf.minDeltasForSnapshot else 1)
      val remoteDir = newRemoteDir()
      withDB(remoteDir, conf) { db =>
        commitVersions(db, 0 until numVersions)
        db.doMaintenance()
        eventually(timeout(1.minute)) {
          assert(db.getDBProperty("rocksdb.compaction-pending") === 0)
          assert(db.getDBProperty("rocksdb.num-running-compactions") === 0)
        }
        val numFiles = (0 until numLevels).map(numFilesAtLevel(db, _)).sum
        assert(expectedNumFiles.contains(numFiles), s"$numFiles files")
      }
      assertReloadedStoreHolds(remoteDir, conf, numVersions, committed = 0 until numVersions)
    }
  }

  testWithChangelogCheckpointingEnabled(
      "snapshots compact a run of small SST files only once it reaches the threshold") {
    val conf = rocksDBConf(enabled = true, threshold = 4)
    withDB(newRemoteDir(), conf) { db =>
      val logAppender = new LogAppender("compact-small-sst-files-run", maxEvents = 10000)
      withLogAppender(logAppender, level = Some(Level.INFO)) {
        // The level alternates large and small files, so it has 8 small files but no run of them.
        for (i <- 0 until 8) {
          commitVersions(db, Seq(2 * i), Some(largeValueBytes))
          commitVersions(db, Seq(2 * i + 1))
        }
        assert(numFilesBelowLevel0(db) === 16)
        // The last small file and the next ones form a run, compacted once it has 4 files.
        commitVersions(db, 16 until 18)
        assert(numFilesBelowLevel0(db) === 18)
        commitVersions(db, 18 until 19)
        assert(numFilesBelowLevel0(db) === 16)
        // The compacted file starts a new run, still below the threshold.
        commitVersions(db, 19 until 21)
        assert(numFilesBelowLevel0(db) === 18)
      }
      assert(compactionsStarted(logAppender) === Seq(
        s"Compacting 4 small SST files of level ${levelWithFiles(db)} for version 19: " +
          "the level has 4 small SST files in runs, and the threshold is 4"))
    }
  }

  testWithChangelogCheckpointingEnabled(
      "snapshots count the small SST files of every run toward the threshold") {
    val conf = rocksDBConf(enabled = true, threshold = 5)
    withDB(newRemoteDir(), conf) { db =>
      val logAppender = new LogAppender("compact-small-sst-files-runs", maxEvents = 10000)
      withLogAppender(logAppender, level = Some(Level.INFO)) {
        // Large files separate the two runs.
        commitVersions(db, Seq(0), Some(largeValueBytes))
        commitVersions(db, 1 until 3)
        commitVersions(db, Seq(3), Some(largeValueBytes))
        commitVersions(db, 4 until 6)
        assert(compactionsStarted(logAppender).isEmpty)
        commitVersions(db, 6 until 7)
      }
      assert(compactionsStarted(logAppender) === Seq(
        s"Compacting 2 small SST files of level ${levelWithFiles(db)} for version 7: " +
          "the level has 5 small SST files in runs, and the threshold is 5"))
      assert(numFilesBelowLevel0(db) === 6)
    }
  }

  testWithChangelogCheckpointingEnabled(
      "a snapshot compacts at most maxSizeMBPerSnapshot of small SST files") {
    val conf = rocksDBConf(enabled = true, threshold = 4)
      .copy(compactSmallFilesMaxSizeMBPerSnapshot = 2)
    withDB(newRemoteDir(), conf) { db =>
      // Of 4 small files of about 700 KB, only the first 2 fit in 2 MB, so 2 of the 4 are left.
      commitVersions(db, 0 until 4, Some(700 * 1024))
      assert(numFilesBelowLevel0(db) === 3)
    }
  }

  testWithChangelogCheckpointingEnabled(
      "snapshots leave the small SST files of level 0 to RocksDB") {
    // Without compactOnCommit, flushed files stay in level 0 until RocksDB compacts them.
    val conf = rocksDBConf(enabled = true, threshold = 2).copy(compactOnCommit = false)
    withDB(newRemoteDir(), conf) { db =>
      val logAppender = new LogAppender("compact-small-sst-files-level-0", maxEvents = 10000)
      withLogAppender(logAppender, level = Some(Level.INFO)) {
        commitVersions(db, 0 until 3)
      }
      assert(numFilesAtLevel(db, 0) === 3)
      assert(compactionsStarted(logAppender).isEmpty)
    }
  }

  testWithChangelogCheckpointingEnabled(
      "a store committed with compaction off compacts its files once enabled") {
    val offConf = rocksDBConf(enabled = false, threshold = 16)
    val remoteDir = newRemoteDir()
    withDB(remoteDir, offConf) { db =>
      commitVersions(db, 0 until 16)
      db.doMaintenance()
      assert(numFilesBelowLevel0(db) === 16)
    }
    val onConf = rocksDBConf(enabled = true, threshold = 16)
    withDB(remoteDir, onConf, version = 16) { db =>
      assert(numFilesBelowLevel0(db) === 16)
      commitVersions(db, 16 until 17)
      assert(numFilesBelowLevel0(db) === 1)
      db.doMaintenance()
    }
    withDB(remoteDir, onConf, version = 17) { db =>
      assert(numFilesBelowLevel0(db) === 1)
    }
    assertReloadedStoreHolds(remoteDir, onConf, version = 17, committed = 0 until 17)
  }

  testWithChangelogCheckpointingEnabled(
      "a store with compacted small SST files reloads and commits with compaction off") {
    val remoteDir = newRemoteDir()
    withDB(remoteDir, rocksDBConf(enabled = true, threshold = 16)) { db =>
      commitVersions(db, 0 until 32)
      db.doMaintenance()
      // Compacted at versions 16 and 31.
      assert(numFilesBelowLevel0(db) === 2)
    }
    val offConf = rocksDBConf(enabled = false, threshold = 16)
    withDB(remoteDir, offConf, version = 32) { db =>
      assert(numFilesBelowLevel0(db) === 2)
      commitVersions(db, 32 until 40)
      db.doMaintenance()
      assert(numFilesBelowLevel0(db) === 10)
    }
    assertReloadedStoreHolds(remoteDir, offConf, version = 40, committed = 0 until 40)
  }
}
