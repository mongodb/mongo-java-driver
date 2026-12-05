/*
 * Copyright 2008-present MongoDB, Inc.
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
import ProjectExtensions.configureJarManifest
import ProjectExtensions.configureMavenPublication

plugins {
    id("project.java")
    id("conventions.test-artifacts")
    id("conventions.test-artifacts-runtime-dependencies")
    id("conventions.test-include-optionals")
    id("conventions.testing-junit")
    id("conventions.testing-spock-exclude-slow")
}

base.archivesName.set("mongodb-driver-legacy")

dependencies {
    api(project(path = ":bson", configuration = "default"))
    api(project(path = ":driver-core", configuration = "default"))
    api(project(path = ":driver-sync", configuration = "default"))

    testImplementation(project(path = ":bson", configuration = "testArtifacts"))
    testImplementation(project(path = ":driver-core", configuration = "testArtifacts"))
    testImplementation(project(path = ":driver-sync", configuration = "testArtifacts"))

    testImplementation(platform(libs.micrometer.observation.bom))
    testImplementation(libs.micrometer.observation)
}

configureMavenPublication {
    pom {
        name.set("The Legacy MongoDB Driver")
        description.set("The Legacy MongoDB Driver")
    }
}

// Disable the manifest for driver-legacy as its not a valid OSGI package
configureJarManifest { attributes["-nomanifest"] = true }

// Runs the instrumentation POC demo. One command: ./gradlew :driver-legacy:telemetryPocDemo. Stop
// it with Ctrl+C.
// The task forwards mongodb.telemetryPoc system properties, so -Dmongodb.telemetryPoc.enabled=false
// proves the kill switch.
val telemetryPocDemo by
    tasks.registering(JavaExec::class) {
        description = "Runs the instrumentation POC demo against a local mongod."
        group = "verification"
        mainClass.set("com.mongodb.telemetry.InstrumentationPocDemo")
        classpath = sourceSets.test.get().runtimeClasspath
        standardInput = System.`in`
        System.getProperties()
            .filterKeys { it.toString().startsWith("mongodb.telemetryPoc") }
            .forEach { key, value -> systemProperty(key.toString(), value) }
    }
