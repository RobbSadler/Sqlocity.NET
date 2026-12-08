# Sqlocity.NET multi-targeting and packaging specification

Status: Ready for implementation
Date: 2026-10-20
Repository: https://github.com/RobbSadler/Sqlocity.NET
Inspected baseline: master at 25a6f9bd4901396407430d45b825b56fdf67546a

## 1. Objective and execution instructions

Produce a testable modern release of Sqlocity.NET targeting net8.0 and net10.0, using Microsoft.Data.SqlClient consistently on both targets, with reliable SDK-based NuGet packaging.

Implement this specification in stages. Establish the smoke-test and package-consumer gate before migrating the complete test suite. Preserve existing public method signatures, assembly name, and namespace unless an explicitly documented incompatibility requires otherwise. Do not publish a package, merge changes, or modify remote branches as part of implementation unless separately authorized.

Before implementation, inspect repository instructions and compare the current branch with the baseline above. If it has advanced, reconcile relevant changes and record the actual starting SHA. Do not overwrite newer work. Version choices below are the approved starting point, not a requirement to downgrade newer compatible dependencies.

## 2. Background and verified baseline

- All six projects (library plus five test projects) currently target only net6.0.
- The library references System.Data.SqlClient 4.8.5, System.Configuration.ConfigurationManager 7.0.0, Microsoft.CSharp 4.7.0, and System.Data.DataSetExtensions 4.5.0.
- The main implementation is src/SqlocityDotNet/SqlocityNetCore.cs, in namespace SqlocityNetCore.
- SQL Server helpers hard-code the System.Data.SqlClient invariant and connection-string builder. String-based provider discovery calls DbProviderFactories.GetFactory without registering the SQL Server provider.
- DbConnectionExtensions.GetDbProviderFactory reflects over a nonpublic ProviderFactory property.
- The SDK project has no explicit PackageId; the adjacent nuspec declares Sqlocity. The project does not configure that nuspec as its pack input.
- Version properties derive from the clock, Deterministic is false, and GenerateAssemblyInfo is false. XML documentation paths are shared across target frameworks.
- Test projects reference NUnit 3.13.3 but have no explicit Microsoft.NET.Test.Sdk or NUnit adapter references. The general and SQL Server projects exclude AddNullableParameterTests.cs.
- Some async exception tests use an async lambda assigned to TestDelegate with Assert.Throws, producing async-void behavior.
- SQL Server test configuration mutates a private configuration field through reflection. Global defaults and event-handler collections require test isolation.
- SQLite Release builds force x86, copy x86/x64 native DLLs, and reference System.configuration.

PR #5 changed the SQL driver to Microsoft.Data.SqlClient 5.2.3, provider names, and exception expectations, alongside unrelated versioning, documentation, PostgreSQL, and SQLite changes. It did not implement multi-targeting or provider registration. PR #6 reverted it. Do not reapply the entire PR wholesale or infer a proven runtime failure from the revert alone.

## 3. Scope and architecture decisions

| Area | Required decision |
| --- | --- |
| Library target frameworks | net8.0;net10.0 |
| Primary runtime | .NET 10 LTS |
| Transitional compatibility | net8.0 asset for existing .NET 8/9 consumers |
| SQL Server provider | Microsoft.Data.SqlClient 6.1.7 on both targets |
| Legacy consumers | Remain on the previous release until explicitly migrated |
| Packaging | One SDK-generated multi-target package |
| Package ID | Explicit; proposed Sqlocity, subject to published-history and ownership verification |
| Release | New major version, first delivered as a prerelease |
| Public identity | Preserve current assembly name, SqlocityNetCore namespace, and public signatures |

.NET 8 and .NET 9 runtime support ends November 10, 2026. .NET 10 support ends November 14, 2028. Retaining a net8.0 asset after runtime end of support is a compatibility commitment, not a supported-runtime claim. Microsoft.Data.SqlClient 6.1 is LTS through August 14, 2028; 6.1.7 is the selected patch as of this specification. Recheck these facts when implementation begins.

Do not add net6.0, net48, or netstandard2.0 in this release. A demonstrated consumer requirement may justify a separately scoped extension. Do not select different SQL providers by target framework.

Out of scope: ORM redesign, new database features, broad naming cleanup, full provider-package separation, unrelated database-driver upgrades, automatic translation of legacy provider names, and Native AOT/trimming support claims.

## 4. Required project and dependency changes

Primary file: src/SqlocityDotNet/SqlocityNetCore.csproj.

1. Replace TargetFramework with TargetFrameworks containing net8.0;net10.0.
2. Remove System.Data.SqlClient and add Microsoft.Data.SqlClient 6.1.7 as a normal transitive runtime dependency. Do not hide it with PrivateAssets=all or suppress its runtime/native assets.
3. Keep System.Configuration.ConfigurationManager because named connection settings remain part of the API. Select and pin a currently supported, non-vulnerable version compatible with both targets. Record the resolved version and rationale; use conditional references only if a single suitable version is unavailable.
4. Attempt removal of Microsoft.CSharp and System.Data.DataSetExtensions for modern targets. Compile and exercise dynamic and DataSet/DataTable paths; retain a package only when a demonstrated dependency requires it.
5. Pin test SDK and adapter versions compatible with the selected NUnit version and both runtimes. A major NUnit upgrade is not required for this migration.
6. Add an appropriate SDK selection policy (for example global.json selecting an installed supported .NET 10 SDK with documented patch roll-forward).
7. Audit direct and transitive dependencies. Resolve introduced vulnerabilities; document baseline findings and any blockers without claiming an audit passed when it did not run.

Keep MySQL, PostgreSQL, and SQLite package upgrades separate from the SQL Server migration. If a dependency blocks the new runtime or has a release-blocking vulnerability, isolate and document the necessary change.

## 5. Required code changes

Primary file: src/SqlocityDotNet/SqlocityNetCore.cs.

### 5.1 SQL Server defaults and factory resolution

- Change ConfigurationSettings.Default.DbProviderFactoryInvariantName to Microsoft.Data.SqlClient.
- Change GetDatabaseCommandForSqlServer to request that invariant and use Microsoft.Data.SqlClient.SqlConnectionStringBuilder.
- Route library string-based provider lookup through one internal resolver. For the Microsoft.Data.SqlClient invariant, return Microsoft.Data.SqlClient.SqlClientFactory.Instance directly. Delegate other invariants to DbProviderFactories.GetFactory, preserving established error behavior where practical.
- The default and explicit Microsoft.Data.SqlClient paths MUST work in a fresh application process without startup registration or prior test initialization.
- Do not register the new factory under System.Data.SqlClient or silently reinterpret that invariant. Document explicit migration of legacy configuration. A consumer may explicitly register an old provider for the generic path, but the library must not depend on or promise that compatibility.
- Preserve generic overloads accepting DbConnection and DbCommand. Do not cast provider-neutral commands to Microsoft-specific types in common execution paths.
- Preserve connection-string/name resolution precedence and ApplicationName behavior. Add tests for both existing and supplied application names.

### 5.2 Provider factory extraction

Replace nonpublic ProviderFactory reflection in DbConnectionExtensions.GetDbProviderFactory with DbProviderFactories.GetFactory(connection). Verify the adapter-based execution paths and at least one non-SQL Server provider.

### 5.3 Configuration

Preserve ConfigurationManager-backed named connection strings and the existing configurable connection-string accessor. Update README examples and SQL Server configuration providerName values to Microsoft.Data.SqlClient. Keep System.Data.Common as the ADO.NET abstraction namespace.

Replace private-field mutation in SQL Server test configuration with the configurable accessor returning ConnectionStringSettings from process environment values. Preserve the documented Sequelocity_SqlServerConnectionString environment-variable name unless a backward-compatible alternative is added. Never commit credentials or print connection strings to logs.

## 6. Packaging and versioning

Use dotnet pack on the SDK project as the sole release packaging path.

- Inspect NuGet history and existing consumers before finalizing PackageId. Proposed identity is Sqlocity because that is the historical nuspec ID; do not assume it matches previously distributed SDK packages.
- Set PackageId explicitly. If published identity cannot be verified, use an explicit provisional identity for local validation and mark identity verification as a publication blocker.
- Choose the next major version from actual published history. Do not assume 2.0.0. Use a prerelease suffix such as alpha.1 for the first candidate.
- Remove timestamp-based VersionSuffix/Version/AssemblyVersion logic. Set an explicit SemVer package version and valid numeric assembly/file versions. Keep assembly version stable within a major release line.
- Enable SDK assembly metadata generation. Preserve COM visibility and GUID attributes in Properties/AssemblyInfo.cs; prevent duplicate generated attributes.
- Enable deterministic builds and CI build metadata. Keep build outputs free of clock-derived identity.
- Use GenerateDocumentationFile with per-framework output paths; remove fixed shared Debug/Release XML paths.
- Include README, LICENSE, repository URL, and source commit metadata. Produce a portable-symbol .snupkg with Source Link support where appropriate.
- Retire the standalone nuspec from the release workflow; remove or clearly archive it so it cannot become a competing source of package metadata.
- Prefer explicit Release packing over GeneratePackageOnBuild. Mark test projects IsPackable=false and IsTestProject=true.
- Verify that the package contains lib/net8.0 and lib/net10.0 assemblies and documentation, correct framework dependency groups, README, and license. Do not manually bundle driver DLLs; preserve normal NuGet dependency/runtime resolution.

Package-consuming sample applications must reference the generated nupkg from a temporary local feed, not the library project. Keep temporary consumers and output packages outside committed source unless deliberately retained as reusable validation fixtures.

## 7. Compatibility and migration requirements

Treat this as a breaking provider migration even if wrapper signatures remain unchanged.

| Risk | Required behavior or evidence |
| --- | --- |
| Provider-specific type identity | Document changed SqlConnection/SqlCommand/SqlParameter/SqlException types; update consumer casts and catches |
| Legacy provider names | Require explicit configuration migration; test understandable unregistered-name failure in an isolated process |
| Encryption/certificates | Preserve secure driver defaults; test trusted and untrusted certificates; never globally add TrustServerCertificate=true or disable encryption |
| Connection-string interpretation | Verify ApplicationName, authentication options, and explicitly supported connection-string settings |
| Native assets | Validate package-consumer deployment on Windows and Linux; document tested architectures |
| Reflection/dynamic mapping | Exercise mapping paths; do not claim trimming or AOT compatibility |
| Non-SQL providers | Preserve registry-based resolution and supplied-connection paths |
| Global settings | Restore defaults and event handlers between tests; serialize tests that mutate shared state |

Development-only certificate overrides must be explicit fixture settings and clearly documented as such. Include an example migration from System.Data.SqlClient providerName and exception handling to Microsoft.Data.SqlClient.

## 8. Test requirements

### 8.1 Test infrastructure

- Add Microsoft.NET.Test.Sdk and NUnit3TestAdapter to runnable test projects with appropriate private build/test dependencies.
- Multi-target relevant tests to net8.0;net10.0.
- Record discovered, executed, passed, failed, and skipped counts. Zero discovered tests is a failure.
- Convert async tests to async Task methods with awaited operations. Use AsyncTestDelegate/Assert.ThrowsAsync for asynchronous failures; eliminate async-void TestDelegate usage and unnecessary Wait/Result calls in changed tests.
- Investigate excluded AddNullableParameterTests.cs files in the general and SQL Server projects. Restore meaningful coverage or document the exact blocker and replacement coverage.
- Separate database-free tests from integration tests using categories or equivalent filters. Missing database configuration must be explicit, not a false pass.

### 8.2 Coverage matrix

| Area | Minimum coverage |
| --- | --- |
| Factory resolution | Fresh-process default SQL Server, explicit new invariant, named settings, unknown/old unregistered invariant, registered non-SQL provider |
| Input objects | Supplied DbConnection and DbCommand |
| Connection strings | Direct string, name lookup, default precedence, missing setting, ApplicationName preservation/injection |
| Execution | Sync/async scalar, nonquery, reader, object/list/map/dynamic results |
| Disconnected results | DataTable and DataSet through provider adapters |
| Parameters | Null/DBNull, nullable values, inferred and explicit types |
| Lifecycle | Automatic close/disposal, retained connection, caller-supplied connection behavior, transaction commit/rollback |
| Events/errors | Pre/post/error handlers, awaited Microsoft.Data.SqlClient.SqlException, cleanup after errors |
| TLS | Trusted certificate succeeds; invalid trust/name fails; explicitly configured development override |
| Packaging | Fresh local-feed consumers for both targets, correct dependency graph, no accidental System.Data.SqlClient dependency |
| Platforms | Windows x64 and Linux x64 for SQL Server; declare any additional tested architectures |

Run SQL Server integration coverage against a documented supported SQL Server version (for example SQL Server 2022). Use an isolated test database or container. Add authentication-specific coverage only for authentication modes the release claims to support; document untested modes.

### 8.3 Other providers

Run existing MySQL and PostgreSQL suites against documented fixtures after the common paths change. Validate SQLite separately on Windows: remove the obsolete System.configuration reference in favor of the correct dependency, reconcile forced x86 versus x64 native assets, and prove execution in the selected architecture. Do not claim Linux SQLite support from successful SQL Server/Linux tests. Any unavailable provider fixture remains a clearly reported release-validation gap.

## 9. Implementation sequence and gates

### Stage A: smallest testable compatibility spike

Implement only the multi-target library, selected SQL driver, internal resolver/default/builder changes, minimum discoverable smoke-test infrastructure, and local packing needed for validation.

Required smoke cases:

1. In a fresh process with no factory registration, create a default SQL Server command and assert its connection is Microsoft.Data.SqlClient.SqlConnection.
2. Repeat with the explicit Microsoft.Data.SqlClient invariant.
3. Connect to the fixture and execute SELECT 1 successfully.
4. Execute invalid SQL asynchronously and assert Microsoft.Data.SqlClient.SqlException through an awaited test.
5. Pack a prerelease locally, install it into a consumer per target, and execute the successful query on Windows and Linux.

Stage A passes only when both framework consumers restore from the nupkg, tests report nonzero executed counts, the query succeeds on both operating systems, and the awaited error case observes the expected provider exception. Do not treat a successful build or project-reference test as package validation. If a required environment is unavailable, report the gate as incomplete rather than passed.

### Stage B: full migration and regression coverage

Complete factory extraction, configuration/bootstrap changes, async-test corrections, excluded nullable-parameter investigation, and the coverage matrix. Validate non-SQL providers and isolate any necessary dependency/platform fixes.

### Stage C: release candidate packaging

Finalize verified package identity, release numbering, deterministic metadata, XML docs, symbols, migration documentation, dependency auditing, and a repeatable CI workflow. Build/test on Windows and Linux using the selected SDK. Do not publish automatically.

## 10. Validation commands and evidence

Adapt paths to actual retained test/consumer projects. Execute from the repository root. These commands describe the intended checks and were not executed when this specification was authored.

```bash
dotnet --info
dotnet restore src/SqlocityDotNet.sln
dotnet build src/SqlocityDotNet/SqlocityNetCore.csproj -c Release --no-restore
dotnet test <smoke-test-project> -c Release -f net8.0 --logger trx
dotnet test <smoke-test-project> -c Release -f net10.0 --logger trx
dotnet pack src/SqlocityDotNet/SqlocityNetCore.csproj -c Release -o <local-feed> -p:PackageVersion=<verified-next-major>-alpha.1
dotnet list src/SqlocityDotNet/SqlocityNetCore.csproj package --vulnerable --include-transitive
```

Configure credentials through the test environment. Repeat applicable tests on Windows and Linux. Install the packed artifact into standalone net8.0 and net10.0 consumers from the local feed and run/publish them; inspect resolved dependencies and runtime/native output. Validate the generated nuspec and archive entries directly. Repeat full regression checks after Stage B changes.

## 11. Definition of done

- [ ] Both library framework assets build successfully.
- [ ] Microsoft.Data.SqlClient is consistent across targets; old driver dependency is removed from the new package graph.
- [ ] Fresh-process SQL Server use needs no startup registration.
- [ ] Generic supplied-object and other-provider paths retain intended behavior.
- [ ] Test discovery is proven and required test cases pass with recorded counts.
- [ ] SQL Server package consumers work on Windows and Linux for both targets.
- [ ] TLS behavior, async errors, adapter paths, nullable parameters, and lifecycle behavior are covered.
- [ ] Other-provider coverage and architecture limits are explicitly reported.
- [ ] Package identity/history and next major version are verified, or publication remains blocked.
- [ ] Package contains correct framework assets, dependency groups, README, license, documentation, and symbols.
- [ ] Build/version metadata is deterministic and not clock-derived.
- [ ] Dependency audit findings are resolved or explicitly documented as release blockers.
- [ ] Migration instructions explain provider names/types, certificate behavior, runtime support, and tested platform scope.
- [ ] Implementation report lists changed files, actual baseline SHA, dependency versions, commands/results, artifact identity, and remaining limitations.
- [ ] No remote publication or merge occurred without separate authorization.

## 12. Sources

Repository inspection was read-only; no builds or tests were executed during planning.

- Repository: https://github.com/RobbSadler/Sqlocity.NET
- Baseline commit: https://github.com/RobbSadler/Sqlocity.NET/commit/25a6f9bd4901396407430d45b825b56fdf67546a
- Driver migration: https://github.com/RobbSadler/Sqlocity.NET/pull/5
- Revert: https://github.com/RobbSadler/Sqlocity.NET/pull/6
- Library project: https://github.com/RobbSadler/Sqlocity.NET/blob/25a6f9bd4901396407430d45b825b56fdf67546a/src/SqlocityDotNet/SqlocityNetCore.csproj
- Implementation: https://github.com/RobbSadler/Sqlocity.NET/blob/25a6f9bd4901396407430d45b825b56fdf67546a/src/SqlocityDotNet/SqlocityNetCore.cs
- Historical nuspec: https://github.com/RobbSadler/Sqlocity.NET/blob/25a6f9bd4901396407430d45b825b56fdf67546a/src/SqlocityDotNet/SqlocityNetCore.nuspec
- .NET support policy: https://dotnet.microsoft.com/en-us/platform/support/policy
- SQL driver lifecycle: https://learn.microsoft.com/en-us/sql/connect/ado-net/sqlclient-driver-support-lifecycle
- Selected driver package: https://www.nuget.org/packages/Microsoft.Data.SqlClient/6.1.7
- Encryption and certificate validation: https://learn.microsoft.com/en-us/sql/connect/ado-net/encryption-and-certificate-validation
- SDK packing: https://learn.microsoft.com/en-us/dotnet/core/tools/dotnet-pack
