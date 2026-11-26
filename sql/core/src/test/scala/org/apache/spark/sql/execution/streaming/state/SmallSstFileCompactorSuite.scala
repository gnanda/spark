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

import org.apache.logging.log4j.Level
import org.mockito.ArgumentMatchers.{any, anyInt, eq => meq, isNull}
import org.mockito.Mockito.{mock, never, verify, when}
import org.rocksdb.{ColumnFamilyMetaData, CompactionJobInfo, CompactionOptions, LevelMetaData, RocksDB => NativeRocksDB, RocksDBException, SstFileMetaData}

import org.apache.spark.SparkFunSuite
import org.apache.spark.sql.internal.SQLConf

class SmallSstFileCompactorSuite extends SparkFunSuite {

  import SmallSstFileCompactor._

  override def beforeAll(): Unit = {
    super.beforeAll()
    // The compactor's CompactionOptions is a native object.
    RocksDBLoader.loadLibrary()
  }

  private val small = 10L * 1024

  private val large = SMALL_SST_FILE_BYTES

  /** A level's file, mocked because SstFileMetaData has no public constructor. */
  private def sstFile(
      name: String,
      size: Long,
      beingCompacted: Boolean = false): SstFileMetaData = {
    val file = mock(classOf[SstFileMetaData])
    when(file.fileName()).thenReturn(name)
    when(file.size()).thenReturn(size)
    when(file.beingCompacted()).thenReturn(beingCompacted)
    file
  }

  /**
   * A native RocksDB whose level 1 holds `files`, mocked because its compaction failures can't be
   * caused on demand.
   */
  private def nativeRocksDBWithLevel1(files: SstFileMetaData*): NativeRocksDB = {
    val levelMeta = mock(classOf[LevelMetaData])
    when(levelMeta.level()).thenReturn(1)
    when(levelMeta.files()).thenReturn(files.asJava)
    val columnFamilyMeta = mock(classOf[ColumnFamilyMetaData])
    when(columnFamilyMeta.levels()).thenReturn(Seq(levelMeta).asJava)
    val db = mock(classOf[NativeRocksDB])
    when(db.numberLevels()).thenReturn(2)
    when(db.getProperty("rocksdb.num-files-at-level1")).thenReturn(files.size.toString)
    when(db.getColumnFamilyMetaData()).thenReturn(columnFamilyMeta)
    db
  }

  private val storeLoggingId = "[small-sst-file-compactor-test]"

  private def withCompactor(
      threshold: Int,
      maxSizeMBPerSnapshot: Long = 8,
      enabled: Boolean = true)(
      func: SmallSstFileCompactor => Unit): Unit = {
    val conf = RocksDBConf().copy(
      compactSmallFilesEnabled = enabled,
      compactSmallFilesThreshold = threshold,
      compactSmallFilesMaxSizeMBPerSnapshot = maxSizeMBPerSnapshot)
    val compactor = new SmallSstFileCompactor(conf, storeLoggingId)
    try {
      func(compactor)
    } finally {
      compactor.close()
    }
  }

  /** The messages of the warnings `appender` saw. */
  private def warnings(appender: LogAppender): Seq[String] =
    appender.loggingEvents.toSeq
      .filter(_.getLevel == Level.WARN)
      .map(_.getMessage.getFormattedMessage)

  private def verifyNoCompaction(db: NativeRocksDB): Unit = {
    verify(db, never()).compactFiles(any(classOf[CompactionOptions]),
      any(classOf[java.util.List[String]]), anyInt(), anyInt(), any[CompactionJobInfo]())
  }

  test("small file compaction settings enforce minimums and prevent byte overflow") {
    val prefix = RocksDBConf.ROCKSDB_SQL_CONF_NAME_PREFIX
    def confFor(name: String, value: String): RocksDBConf = {
      val sqlConf = new SQLConf
      sqlConf.setConfString(s"$prefix.$name", value)
      RocksDBConf(StateStoreConf(sqlConf))
    }
    assert(confFor("compactSmallFiles.threshold", "2").compactSmallFilesThreshold === 2)
    assert(confFor("compactSmallFiles.maxSizeMBPerSnapshot", "2")
      .compactSmallFilesMaxSizeMBPerSnapshot === 2L)
    Seq("0", "1").foreach { value =>
      intercept[IllegalArgumentException] { confFor("compactSmallFiles.threshold", value) }
      intercept[IllegalArgumentException] {
        confFor("compactSmallFiles.maxSizeMBPerSnapshot", value)
      }
    }
    intercept[IllegalArgumentException] {
      confFor("compactSmallFiles.maxSizeMBPerSnapshot", Long.MaxValue.toString)
    }
  }

  test("compactableRuns finds the runs of two or more adjacent small files") {
    def runNames(files: SstFileMetaData*): Seq[Seq[String]] =
      compactableRuns(files).map(_.map(_.fileName()))
    assert(runNames(sstFile("a", small), sstFile("L1", large), sstFile("b", small),
      sstFile("c", small), sstFile("L2", large), sstFile("d", small), sstFile("e", small),
      sstFile("f", small)) === Seq(Seq("b", "c"), Seq("d", "e", "f")))
    // Small files that sit only next to large files don't form a run.
    assert(runNames(sstFile("a", small), sstFile("L", large), sstFile("b", small)).isEmpty)
    assert(runNames(sstFile("a", small), sstFile("b", small),
      sstFile("c", small, beingCompacted = true), sstFile("d", small)) === Seq(Seq("a", "b")))
  }

  test("firstFilesUpToBytes takes files until the next one would pass the limit") {
    val files = (1 to 20).map(i => sstFile(s"f$i", 900L * 1024))
    // Nine 900 KB files fit in 8 MB, ten do not.
    assert(firstFilesUpToBytes(files, maxBytes = 8L * 1024 * 1024).map(_.fileName()) ===
      (1 to 9).map(i => s"f$i"))
    // A file that brings the total to exactly the limit is taken.
    val mixedFiles = Seq(sstFile("a", 3L), sstFile("b", 5L), sstFile("c", 1L))
    assert(firstFilesUpToBytes(mixedFiles, maxBytes = 8L).map(_.fileName()) === Seq("a", "b"))
    // A later file that would still fit isn't taken, since the files must be adjacent.
    val gapFiles = Seq(sstFile("a", 3L), sstFile("b", 6L), sstFile("c", 1L))
    assert(firstFilesUpToBytes(gapFiles, maxBytes = 8L).map(_.fileName()) === Seq("a"))
  }

  test("compactSmallFiles compacts the first run once the runs reach the threshold") {
    val db = nativeRocksDBWithLevel1(sstFile("a", small), sstFile("b", small),
      sstFile("L", large), sstFile("c", small), sstFile("d", small), sstFile("e", small))
    when(db.compactFiles(any(classOf[CompactionOptions]), any(classOf[java.util.List[String]]),
      anyInt(), anyInt(), any[CompactionJobInfo]())).thenReturn(Seq("f").asJava)
    withCompactor(threshold = 5) { compactor =>
      compactor.compactSmallFiles(db, version = 1)
    }
    verify(db).compactFiles(any(classOf[CompactionOptions]), meq(Seq("a", "b").asJava), meq(1),
      meq(-1), isNull[CompactionJobInfo]())
  }

  test("compactSmallFiles logs a failed compactFiles instead of throwing it") {
    val db = nativeRocksDBWithLevel1(sstFile("a", small), sstFile("b", small))
    when(db.compactFiles(any(classOf[CompactionOptions]), any(classOf[java.util.List[String]]),
      anyInt(), anyInt(), any[CompactionJobInfo]()))
      .thenThrow(new RocksDBException("Injected compactFiles failure"))
    val logAppender = new LogAppender("compact-files-failure")
    withLogAppender(logAppender, level = Some(Level.WARN)) {
      withCompactor(threshold = 2) { compactor =>
        compactor.compactSmallFiles(db, version = 1)
      }
    }
    assert(warnings(logAppender) ===
      Seq("Failed to compact 2 small SST files of level 1 for version 1"))
  }

  test("compactSmallFiles logs a failed read of the SST file list instead of throwing it") {
    val db = nativeRocksDBWithLevel1(sstFile("a", small), sstFile("b", small))
    when(db.getColumnFamilyMetaData())
      .thenThrow(new IllegalStateException("Injected getColumnFamilyMetaData failure"))
    val logAppender = new LogAppender("file-list-failure")
    withLogAppender(logAppender, level = Some(Level.WARN)) {
      withCompactor(threshold = 2) { compactor =>
        compactor.compactSmallFiles(db, version = 1)
      }
    }
    assert(warnings(logAppender) ===
      Seq("Failed to list the SST files to compact for version 1"))
    verifyNoCompaction(db)
  }

  test("the compactor's logs name the store") {
    val db = nativeRocksDBWithLevel1(sstFile("a", small), sstFile("b", small))
    when(db.compactFiles(any(classOf[CompactionOptions]), any(classOf[java.util.List[String]]),
      anyInt(), anyInt(), any[CompactionJobInfo]())).thenReturn(Seq("c").asJava)
    val logAppender = new LogAppender("compactor-logger-name")
    withLogAppender(logAppender, level = Some(Level.INFO)) {
      withCompactor(threshold = 2) { compactor =>
        compactor.compactSmallFiles(db, version = 1)
      }
    }
    assert(logAppender.loggingEvents.map(_.getLoggerName)
      .filter(_.startsWith(classOf[SmallSstFileCompactor].getName)).toSet ===
      Set(s"${classOf[SmallSstFileCompactor].getName} $storeLoggingId"))
  }

  test("compactSmallFiles reads nothing when disabled") {
    val db = nativeRocksDBWithLevel1(sstFile("a", small), sstFile("b", small))
    withCompactor(threshold = 2, enabled = false) { compactor =>
      compactor.compactSmallFiles(db, version = 1)
    }
    verify(db, never()).numberLevels()
    verify(db, never()).getColumnFamilyMetaData()
    verifyNoCompaction(db)
  }

  test("compactSmallFiles reads no SST file list while every level is below the threshold") {
    val db = nativeRocksDBWithLevel1(sstFile("a", small), sstFile("b", small))
    withCompactor(threshold = 3) { compactor =>
      compactor.compactSmallFiles(db, version = 1)
    }
    verify(db, never()).getColumnFamilyMetaData()
  }

  test("compactSmallFiles compacts nothing when the size limit fits fewer than two files") {
    val db = nativeRocksDBWithLevel1(sstFile("a", 700L * 1024), sstFile("b", 700L * 1024))
    withCompactor(threshold = 2, maxSizeMBPerSnapshot = 1) { compactor =>
      compactor.compactSmallFiles(db, version = 1)
    }
    verifyNoCompaction(db)
  }

  test("compactSmallFiles compacts nothing in a level without runs, even at threshold 0") {
    val db = nativeRocksDBWithLevel1(sstFile("a", small), sstFile("L", large))
    withCompactor(threshold = 0) { compactor =>
      compactor.compactSmallFiles(db, version = 1)
    }
    verifyNoCompaction(db)
  }
}
