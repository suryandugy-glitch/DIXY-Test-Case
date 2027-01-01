# DIXY Test Case

Small Java concurrency and runtime experiments used to validate thread behavior and reproducible command-line execution.

## Contents

- `FourThreads (1).java` — four-thread example.
- `HelloWorld.java` — minimal Java entry point.
- `.jar` files — previously built artifacts for quick comparison.
- `run.sh` — shell helper for compiling/running the examples.

## Run locally

Requires a JDK 17+ installation.

```bash
javac HelloWorld.java
java HelloWorld

cp "FourThreads (1).java" FourThreads.java
javac FourThreads.java
java FourThreads
```

On Windows, use `Copy-Item 'FourThreads (1).java' FourThreads.java` before compiling. The checked-in JAR files are reference outputs; rebuild them when the source changes.

## Status

This is an educational test-case repository, not a deployed web product. It is kept intentionally small and deterministic for debugging JVM behavior.

## License

See [LICENSE](LICENSE).
