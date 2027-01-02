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

package org.apache.seatunnel.core.starter.flink.execution;

import org.apache.seatunnel.shade.com.typesafe.config.Config;
import org.apache.seatunnel.shade.com.typesafe.config.ConfigFactory;

import org.apache.seatunnel.core.starter.flink.utils.EnvironmentUtil;

import org.apache.flink.configuration.Configuration;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class FlinkRuntimeEnvironmentTest {

    private static final String OPTION =
            "execution.checkpointing.checkpoints-after-tasks-finish.enabled";

    /** An empty value means that the option is not set. */
    @ParameterizedTest
    @CsvSource({
        "1.14.6,,true",
        "1.14.6,false,false",
        "1.14.6,true,true",
        "1.13.6,,",
        "1.12.7,,",
        "1.13.6,true,true"
    })
    void testCheckpointAfterTasksFinish(String flinkVersion, String userValue, String expected) {
        Config config =
                ConfigFactory.parseString(
                        userValue == null ? "" : "flink." + OPTION + " = " + userValue);
        Configuration configuration = new Configuration();
        EnvironmentUtil.initConfiguration(
                FlinkRuntimeEnvironment.withCheckpointAfterTasksFinish(config, flinkVersion),
                configuration);
        Assertions.assertEquals(expected, configuration.getString(OPTION, null));
    }
}
