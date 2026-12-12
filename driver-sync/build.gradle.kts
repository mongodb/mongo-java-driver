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
import project.DEFAULT_JAVA_VERSION

plugins {
    id("project.java")
    id("conventions.test-artifacts")
    id("conventions.test-artifacts-runtime-dependencies")
    id("conventions.test-include-optionals")
    id("conventions.testing-mockito")
    id("conventions.testing-junit")
    id("conventions.testing-spock-exclude-slow")
}

base.archivesName.set("mongodb-driver-sync")

dependencies {
    api(project(path = ":bson", configuration = "default"))
    api(project(path = ":driver-core", configuration = "default"))
    compileOnly(project(path = ":mongodb-crypt", configuration = "default"))

    testImplementation(project(path = ":bson", configuration = "testArtifacts"))
    testImplementation(project(path = ":driver-core", configuration = "testArtifacts"))

    optionalImplementation(platform(libs.micrometer.observation.bom))
    optionalImplementation(libs.micrometer.observation)

    // lambda testing
    testImplementation(libs.aws.lambda.core)

    // Tracing testing
    testImplementation(platform(libs.micrometer.tracing.integration.test.bom))
    testImplementation(libs.micrometer.tracing.integration.test) { exclude(group = "org.junit.jupiter") }
}

tasks.withType<Test> {
    // Needed for MicrometerProseTest to set env variable programmatically (calls
    // `field.setAccessible(true)`)
    val testJavaVersion: Int = findProperty("javaVersion")?.toString()?.toInt() ?: DEFAULT_JAVA_VERSION
    if (testJavaVersion >= DEFAULT_JAVA_VERSION) {
        jvmArgs("--add-opens=java.base/java.util=ALL-UNNAMED")
    }
}

configureMavenPublication {
    pom {
        name.set("MongoDB Driver")
        description.set("The MongoDB Synchronous Driver")
    }
}

configureJarManifest {
    attributes["Automatic-Module-Name"] = "org.mongodb.driver.sync.client"
    attributes["Bundle-SymbolicName"] = "org.mongodb.driver-sync"
    attributes["Import-Package"] =
        listOf(
                "com.mongodb.crypt.capi.*;resolution:=optional",
                "com.mongodb.internal.crypt.capi.*;resolution:=optional",
                "*",
            )
            .joinToString(",")
}

// Runs the instrumentation POC demo. One command: ./gradlew :driver-sync:telemetryPocDemo. Stop
// it with Ctrl+C.
// The task forwards the mongodb.telemetryPoc system properties, for example the sample interval.
val telemetryPocDemo by
    tasks.registering(JavaExec::class) {
        description = "Runs the instrumentation POC demo against a local mongod."
        group = "verification"
        mainClass.set("com.mongodb.InstrumentationPocDemo")
        classpath = sourceSets.test.get().runtimeClasspath
        standardInput = System.`in`
        System.getProperties()
            .filterKeys { it.toString().startsWith("mongodb.telemetryPoc") }
            .forEach { key, value -> systemProperty(key.toString(), value) }
    }
