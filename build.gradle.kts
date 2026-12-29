plugins {
    `java-library`
    `maven-publish`
}

group = "com.cajunsystems"
version = "0.1.0-SNAPSHOT"

repositories { mavenCentral() }

dependencies {
    testImplementation(platform("org.junit:junit-bom:5.11.4"))
    testImplementation("org.junit.jupiter:junit-jupiter")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

// Only Fiber needs this: it runs on the JDK's own continuations, which it does not export.
val continuations = "--add-exports=java.base/jdk.internal.vm=ALL-UNNAMED"

java {
    // Not `release`, which does not go with --add-exports.
    sourceCompatibility = JavaVersion.VERSION_21
    targetCompatibility = JavaVersion.VERSION_21
    withSourcesJar()
    withJavadocJar()
}

val bench: SourceSet = sourceSets.create("bench") {
    compileClasspath += sourceSets.main.get().output
    runtimeClasspath += sourceSets.main.get().output
}

tasks.withType<JavaCompile>().configureEach {
    options.encoding = "UTF-8"
    options.compilerArgs.add(continuations)
}
tasks.javadoc {
    (options as StandardJavadocDocletOptions).apply {
        addStringOption("-add-exports", "java.base/jdk.internal.vm=ALL-UNNAMED")
        addStringOption("Xdoclint:all,-missing", "-quiet")
    }
}
tasks.jar { manifest { attributes("Automatic-Module-Name" to "com.cajunsystems.spindle") } }

tasks.test {
    useJUnitPlatform()
    jvmArgs(continuations)
    testLogging { exceptionFormat = org.gradle.api.tasks.testing.logging.TestExceptionFormat.FULL }
}
tasks.check { dependsOn(bench.classesTaskName) }

tasks.register<JavaExec>("stress") {
    description = "Runs random scenarios: --args=\"<workers> <seconds> [seed]\"."
    group = "verification"
    mainClass = "com.cajunsystems.spindle.Stress"
    classpath = sourceSets.test.get().runtimeClasspath
    jvmArgs("-Xmx4g", continuations)
    enableAssertions = true   // Task.run checks that no two threads poll a task at once
    args("4", "30")
}

// MODE=single also limits the harness's driver, a virtual thread, to one carrier.
fun benchmark(name: String, main: String, about: String) = tasks.register<JavaExec>(name) {
    description = "$about Settings are environment variables: see the README."
    group = "verification"
    mainClass = "com.cajunsystems.spindle.bench.$main"
    classpath = bench.runtimeClasspath
    jvmArgs("-Xmx4g", continuations)
    if (System.getenv("MODE") == "single") {
        jvmArgs("-Djdk.virtualThreadScheduler.parallelism=1", "-Djdk.virtualThreadScheduler.maxPoolSize=1")
    }
}
benchmark("bench", "SpindleBench", "Measures actors and hand-written tasks.")
benchmark("fiberBench", "SpindleFiberBench", "Measures fibers.")

publishing {
    publications.create<MavenPublication>("maven") {
        from(components["java"])
        pom {
            name = "Spindle"
            description = "A Tokio-inspired task runtime for the JVM"
            url = "https://github.com/CajunSystems/spindle"
            licenses {
                license {
                    name = "MIT License"
                    url = "https://opensource.org/license/mit"
                }
            }
            developers { developer { organization = "CajunSystems" } }
            scm {
                url = "https://github.com/CajunSystems/spindle"
                connection = "scm:git:https://github.com/CajunSystems/spindle.git"
            }
        }
    }
}
