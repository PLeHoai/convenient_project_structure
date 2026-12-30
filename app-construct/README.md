# `app-construct` — Spring Boot Service Architecture Blueprint

`app-construct` (`com.convpack.app_construct.*`) is the reference Spring Boot application blueprint in this repository. It serves as a reusable structural guide — and source reference for future scaffolding skills — when bootstrapping new ConvPack microservices on **Java 21** and **Spring Boot 4.1.1**.

> **Status:** **Template / Sample App** — Contains working structural skeletons and conventions (`controller` → `usecase` → `service` → `repo`) rather than production business logic or database bindings.

---

## 1. Namespace & Package Boundary

All template classes live under **`com.convpack.app_construct.*`** so the blueprint remains cleanly isolated from shared ConvPack libraries (`cvp-common`, `cvp-security`, `cvp-proto`, `cvp-eventbus`, `cvp-eventbus-v2`):

- **`com.convpack.app_construct.Main`** — Spring Boot entry point (`@SpringBootApplication`). Retains `@ComponentScan(basePackages = {"com.convpack"})` so shared platform beans from `cvp-common` and `cvp-security` are discovered automatically alongside feature beans.
- **`com.convpack.app_construct.<feature>.*`** — Feature vertical slice (demonstrated with `news`):
  - `controller` & `controller.dto` — HTTP contract interface (`MyNewController`), package-private `@RestController` implementation (`MyNewControllerImpl`), and request/response DTOs (`CreateMyNewReq`, `MyNewRes`).
  - `usecase` — Orchestration boundary (`UcCreateMyNewByUser` + package-private `@Service` `UcCreateMyNewByUserImpl`) that coordinates repositories, domain services, authenticated user context (`CvpUserInfo`), and request timestamps.
  - `service` & `service.dto` — Domain service interface (`MyNewService`), package-private `@Service` implementation (`MyNewServiceImpl`), and typed input/output DTOs (`NewMyNewInput`, `NewMyNew`, `UpdateMyNewInput`, `UpdatedMyNew`).
  - `repo` & `repo.model` — Persistence contract (`MyNewRepo`), package-private `@Repository` adapter (`MyNewRepoImpl`, adaptable to JPA `EntityManager`, `MongoTemplate`, `Neo4jTemplate`, etc.), domain entity (`MyNew`), and creator/updater builders (`MyNewCreator`, `MyNewUpdater`).

---

## 2. Core Conventions Captured in This Blueprint

1. **Interface + Package-Private Implementation**: Each layer exposes a `public` interface (`MyNewController`, `UcCreateMyNewByUser`, `MyNewService`, `MyNewRepo`) backed by a package-private `*Impl` class. Callers depend only on contracts, never concrete implementations.
2. **Controlled Model Construction (`RepoModelCreator` / `RepoModelUpdater`)**: Domain entities (`MyNew`) restrict their constructors, builder, and setters to package-private access (`AccessLevel.PACKAGE`). Creation and updates flow through `MyNewCreator` (generates time-ordered UUIDv7 via `Generators.timeBasedEpochRandomGenerator()` and stamps `createdBy` / `createdAt`) and `MyNewUpdater` (uses `toBuilder()` and stamps `updatedBy` / `updatedAt`) backed by `cvp-common`.
3. **Explicit Layer DTOs**: HTTP request/response types (`controller.dto`) stay separate from domain service command/result objects (`service.dto`) and persistence models (`repo.model`).
4. **Shared Platform Wiring**:
   - `cvp-common` provides `CvpSnapUserInfo`, `RepoModelCreator<T>`, `RepoModelUpdater<T>`, and shared datetime defaults.
   - `cvp-security` provides `CvpUserInfo` (`@AuthenticationPrincipal`) and conditional `CvpSecurityConfig`.

---

## 3. Configuration & Dependencies

Default configuration lives in [`src/main/resources/application.yaml`](./src/main/resources/application.yaml):

```yaml
spring:
  application:
    name: app-construct

server:
  port: 30100
```

[`pom.xml`](./pom.xml) wires `cvp-common`, `cvp-security`, `spring-boot-starter-web`, `spring-boot-starter-security`, `spring-boot-validation`, `java-uuid-generator`, and `lombok`, with commented starter blocks ready to enable when adding JPA, Actuator, RestClient, OpenAPI (`springdoc`), or Spring Boot test starters.

---

## 4. Reusing This Blueprint for a New Repository or Skill

When scaffolding a new microservice from `app-construct` (manually or via an automated skill):

1. **Rename the base package**: Replace `com.convpack.app_construct` with your target service namespace (e.g., `com.convpack.billing`).
2. **Keep shared library imports unchanged**: Leave `com.convpack.repo.*`, `com.convpack.user.*`, and `com.convpack.eventbus.v2.*` pointing to the shared ConvPack artifacts.
3. **Verify `@ComponentScan`**: Keep `@ComponentScan(basePackages = {"com.convpack"})` on `Main` while `cvp-common` / `cvp-security` rely on component scanning (or narrow once all shared starters ship `AutoConfiguration.imports`).
4. **Update service metadata**: Set `<artifactId>` in `pom.xml`, `spring.application.name`, and `server.port` in `application.yaml`.
5. **Replace the sample `news` slice**: Mirror `controller` → `usecase` → `service` → `repo` for your first real domain aggregate, uncomment required persistence/observability starters in `pom.xml`, and add `cvp-eventbus-v2` if the service publishes or consumes events.

---

## Related Documentation

- [Repository Root README](../README.md)
- [`cvp-eventbus-v2` Developer Integration Guide](../cvp-eventbus-v2/docs/INTEGRATION_GUIDE.md)
