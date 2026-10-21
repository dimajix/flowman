/*
 * Copyright (C) 2026 The Flowman Authors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.dimajix.flowman.execution

import org.apache.spark.scheduler.SparkListener
import org.apache.spark.scheduler.SparkListenerJobEnd
import org.apache.spark.scheduler.SparkListenerJobStart
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.dimajix.flowman.config.FlowmanConf
import com.dimajix.flowman.model.JobIdentifier
import com.dimajix.flowman.model.Module
import com.dimajix.flowman.types.RangeValue
import com.dimajix.spark.testing.LocalSparkSession


class ParallelExecutionTest extends AnyFlatSpec with Matchers with LocalSparkSession {
    private val numTargets = 8

    private def spec(basedir:String) : String = {
        val mappings = (1 to numTargets).map { i =>
            s"""  input_$i:
               |    kind: sql
               |    sql: "SELECT id, id % 97 AS k FROM range(0, ${200000 * i})"
               |  agg_$i:
               |    kind: aggregate
               |    input: input_$i
               |    dimensions:
               |      - k
               |    aggregations:
               |      cnt: "COUNT(*)"
               |      total: "SUM(id)"
               |""".stripMargin
        }.mkString
        val relations = (1 to numTargets).map { i =>
            s"""  rel_$i:
               |    kind: file
               |    format: parquet
               |    location: $basedir/rel_$i
               |""".stripMargin
        }.mkString
        val targets = (1 to numTargets).map { i =>
            s"""  tgt_$i:
               |    kind: relation
               |    mapping: agg_$i
               |    relation: rel_$i
               |""".stripMargin
        }.mkString
        val partitionedRelations = (1 to numTargets).map { i =>
            s"""  prel_$i:
               |    kind: file
               |    format: parquet
               |    location: $basedir/prel_$i
               |    partitions:
               |      - name: year
               |        type: integer
               |""".stripMargin
        }.mkString
        val partitionedTargets = (1 to numTargets).map { i =>
            s"""  ptgt_$i:
               |    kind: relation
               |    mapping: agg_$i
               |    relation: prel_$i
               |    partition:
               |      year: $$year
               |""".stripMargin
        }.mkString
        val targetList = (1 to numTargets).map(i => s"      - tgt_$i\n").mkString
        val partitionedTargetList = (1 to numTargets).map(i => s"      - ptgt_$i\n").mkString

        s"""config:
           |  - flowman.execution.executor.class=com.dimajix.flowman.execution.ParallelExecutor
           |  - flowman.execution.executor.parallelism=4
           |
           |mappings:
           |$mappings
           |relations:
           |$relations$partitionedRelations
           |targets:
           |$targets$partitionedTargets
           |jobs:
           |  main:
           |    targets:
           |$targetList
           |  years:
           |    parameters:
           |      - name: year
           |        type: Integer
           |    targets:
           |$partitionedTargetList""".stripMargin
    }

    "The ParallelExecutor" should "build multiple targets with Spark in parallel" in {
        val basedir = tempDir.toPath.resolve("parallel").toUri.toString
        val project = Module.read.string(spec(basedir)).toProject("project")
        val session = Session.builder()
            .withSparkSession(spark)
            .withProject(project)
            .build()
        val context = session.getContext(project)
        val job = context.getJob(JobIdentifier("main"))

        session.flowmanConf.getConf(FlowmanConf.EXECUTION_EXECUTOR_CLASS) should be (classOf[ParallelExecutor])

        // Track the maximum number of concurrently running Spark jobs
        val lock = new Object
        var running = 0
        var maxRunning = 0
        val listener = new SparkListener {
            override def onJobStart(jobStart: SparkListenerJobStart): Unit = lock.synchronized {
                running += 1
                maxRunning = math.max(maxRunning, running)
            }
            override def onJobEnd(jobEnd: SparkListenerJobEnd): Unit = lock.synchronized {
                running -= 1
            }
        }
        spark.sparkContext.addSparkListener(listener)

        val runner = session.runner
        try {
            (1 to 5).foreach { _ =>
                runner.executeJob(job, Seq(Phase.CREATE, Phase.BUILD), force = true) should be (Status.SUCCESS)
            }
        }
        finally {
            spark.sparkContext.removeSparkListener(listener)
        }

        lock.synchronized(maxRunning) should be > 1

        session.shutdown()
    }

    it should "build multiple job instances in parallel" in {
        val basedir = tempDir.toPath.resolve("parallel-jobs").toUri.toString
        val project = Module.read.string(spec(basedir)).toProject("project")
        val session = Session.builder()
            .withSparkSession(spark)
            .withProject(project)
            .build()
        val context = session.getContext(project)
        val job = context.getJob(JobIdentifier("years"))

        val coordinator = new JobCoordinator(session, force = true, parallelism = 4)
        (1 to 3).foreach { _ =>
            coordinator.execute(job, Seq(Phase.CREATE, Phase.BUILD), Map("year" -> RangeValue("2000", "2008"))) should be (Status.SUCCESS)
        }

        session.shutdown()
    }
}
