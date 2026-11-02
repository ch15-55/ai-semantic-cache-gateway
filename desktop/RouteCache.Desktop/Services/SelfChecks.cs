using System.Text.Json;
using System.Net;
using System.Net.Http;
using System.Text;
using RouteCache.Desktop.Models;
using RouteCache.Desktop.ViewModels;

namespace RouteCache.Desktop.Services;

/// <summary>CI-only deterministic checks. No UI, network, load generation or resource probes.</summary>
public static class SelfChecks
{
    public static async Task<int> RunAsync(string output)
    {
        var results = new List<object>();
        int failures = 0;
        bool completed = false, reportWritten = false;
        string lastCheck = "bootstrap";
        void Progress() => CheckDiagnostics.Write(output, new { version = "0.3.0", scope = "pure-client-contract-checks", completed = false, status = "running", failures = Math.Max(1, failures), observed_check_failures = failures, last_check = lastCheck, checks = results, interactive_ui_verified = false, e2e_verified = false });
        void Check(string name, Action check)
        {
            lastCheck = name; Progress();
            try { check(); results.Add(new { name, passed = true }); }
            catch (Exception ex) { failures++; results.Add(new { name, passed = false, error = ex.GetType().Name, diagnostic = CheckDiagnostics.Describe(ex, name) }); }
        }
        async Task CheckAsync(string name, Func<Task> check)
        {
            lastCheck = name; Progress();
            try { await check(); results.Add(new { name, passed = true }); }
            catch (Exception ex) { failures++; results.Add(new { name, passed = false, error = ex.GetType().Name, diagnostic = CheckDiagnostics.Describe(ex, name) }); }
        }
        static void Require(bool condition) { if (!condition) throw new InvalidOperationException(); }
        static void Reject(Action action) { try { action(); } catch (FormatException) { return; } throw new InvalidOperationException(); }
        try
        {
        Progress();
        Check("mock_demo_visible_native_navigation", () =>
        {
            using var source = typeof(MainViewModel).Assembly.GetManifestResourceStream("RouteCache.Desktop.Validation.MainWindow.xaml")!;
            using var reader = new StreamReader(source); string xaml = reader.ReadToEnd();
            Require(xaml.Contains("MockDemoNavigation") && xaml.Contains("MockDemoTitle") && xaml.Contains("StartMockDemoButton") && xaml.Contains("MockDemoTtftChart"));
        });
        Check("mock_demo_four_scenarios_defaults_and_200_limit", () =>
        {
            using var vm = new MockDemoViewModel(() => null, () => true, () => Task.CompletedTask, _ => Task.CompletedTask, _ => Task.CompletedTask, () => { }, _ => { }, new SessionStore(Path.Combine(Path.GetTempPath(), Guid.NewGuid().ToString("N"), "session.dpapi")), new LocalSession());
            var request = vm.BuildRequest(); Require(request.Concurrency == 2 && request.DurationSeconds == 30 && request.MockDemo is { MaxRequests: 64, RepeatRatio: .5 } && request.Inputs.Count == 2);
            Require(request.MockConfig is { PrefillMs: 30, DecodeMs: 2, TokensMin: 16, TokensMax: 32, QueueCapMs: 100, PrefixCacheCapacity: 0 });
            Require(ClientTaskPolicy.MockConcurrencyLimit(300) == 200 && ClientTaskPolicy.MockConcurrencyLimit(17) == 17 && ClientTaskPolicy.ConcurrencyLimit(300) == 300);
            vm.Concurrency = "201"; Reject(() => vm.BuildRequest()); vm.Concurrency = "200"; Require(vm.BuildRequest().Concurrency == 200);
            vm.SelectedScenario = vm.Scenarios[0]; Require(vm.BuildRequest().MockDemo!.RepeatRatio == 0);
            vm.SelectedScenario = vm.Scenarios[2]; Require(vm.BuildRequest() is { Concurrency: 8, MockConfig: { MaxInflight: 2, QueueThreshold: 1, QueueSlopeMs: 100, QueueCapMs: 500 } });
            vm.SelectedScenario = vm.Scenarios[3]; Require(vm.BuildRequest().MockConfig is { ErrorRate: 0, OverloadRate: .2, UnavailableRate: .2 });
            vm.SelectedScenario = vm.Scenarios[1]; Require(vm.BuildRequest().MockConfig is { QueueCapMs: 100, MaxInflight: 200, OverloadRate: 0, UnavailableRate: 0 });
            Require(new MockConfig() is { PrefillMs: 120, DecodeMs: 8, TokensMin: 20, TokensMax: 80, QueueCapMs: 1500, PrefixCacheCapacity: 64 });
        });
        Check("mock_demo_503_injection_is_independent_and_sum_bounded", () =>
        {
            var settings = new MockSettingsViewModel { UnavailableRate = ".4", OverloadRate = ".4", ErrorRate = ".3" }; Reject(() => settings.Build());
            settings.ErrorRate = ".2"; Require(settings.Build().UnavailableRate == .4);
        });
        await CheckAsync("mock_demo_missing_runtime_reports_component_and_recovery", async () =>
        {
            string missing = Path.Combine(Path.GetTempPath(), Guid.NewGuid().ToString("N"));
            try { await new LocalMockRuntime(missing, Path.Combine(missing, "state")).EnsureAsync(); throw new InvalidOperationException(); }
            catch (FormatException ex) { Require(ex.Message.Contains("runtime-manifest.json") && ex.Message.Contains("安装")); }
        });
        await CheckAsync("mock_demo_preview_api_consumes_server_plan_without_regeneration", async () =>
        {
            using var handler = new MockDemoContractHandler(); using var client = new AcceptanceApi("http://127.0.0.1:1/", "ci-management-token", handler);
            var preview = await client.PreviewMockDemoAsync(new CreateTaskRequest { Mode = "mock", MockDemo = new MockDemoOptions(), Inputs = ["template"] });
            Require(preview.Plan.Planned == 2 && preview.Plan.Entries[1].IdentityIndex == 0 && preview.NormalizedRequest.MockDemo!.Path == "direct");
            Require(handler.Path == "/api/v1/mock-demo/preview" && handler.Authenticated && handler.Body.Contains("mock_demo"));
        });
        await CheckAsync("unresolved_original_identity_blocks_bootstrap_and_preserves_session", async () =>
        {
            foreach (string identity in new[] { "task", "task_pending", "standard_run", "standard_pending", "comparison", "comparison_pending" })
            {
                string directory = Path.Combine(Path.GetTempPath(), "routecache-unresolved-" + Guid.NewGuid().ToString("N"));
                var original = new LocalSession { ServerUrl = "https://original-manager.invalid/", ManagementToken = "ci-management-token" };
                switch (identity)
                {
                    case "task": original.RunId = "unknown-task"; break;
                    case "task_pending": original.PendingKey = "same-task-key"; original.PendingRequestJson = "{}"; break;
                    case "standard_run": original.StandardRunId = "unknown-standard"; break;
                    case "standard_pending": original.StandardPendingKey = "same-standard-key"; original.StandardPendingApprovalId = "approval"; break;
                    case "comparison": original.MockComparisonId = "unknown-comparison"; break;
                    case "comparison_pending": original.MockComparisonKey = "same-comparison-key"; original.MockComparisonRequest = "{}"; break;
                }
                var localStore = new SessionStore(Path.Combine(directory, "session.dpapi")); localStore.Save(original);
                var handler = new FakeManagerHandler(); var connection = new ManagementConnection((url, token) => new AcceptanceApi(url, token, handler));
                var runtime = new LocalMockRuntime(Path.Combine(directory, "bundle"), Path.Combine(directory, "runtime"));
                using var vm = new MainViewModel(localStore, connection, runtime);
                try { await vm.EnsureLocalMockAsync(); throw new InvalidOperationException("unresolved identity switched runtime"); }
                catch (FormatException ex) { Require(ex.Message.Contains("原服务器")); }
                Require(runtime.EnsureAttempts == 0 && handler.CreateAttempts == 0 && handler.HealthReads == 0 && connection.Api is null && vm.ServerUrl == original.ServerUrl);
                Require(JsonSerializer.Serialize(localStore.Load()) == JsonSerializer.Serialize(original));
                File.Delete(Path.Combine(directory, "session.dpapi")); Directory.Delete(directory);
            }
        });
        Check("window_readonly_bindings_never_use_default_two_way", () => Require(XamlBindingChecks.InspectEmbeddedWindow().Count == 0));
        Check("range_value_readonly_regression_detected_without_window", () =>
        {
            var invalid = System.Xml.Linq.XDocument.Parse("<Window xmlns='http://schemas.microsoft.com/winfx/2006/xaml/presentation'><ProgressBar Value='{Binding Progress}'/></Window>");
            var valid = System.Xml.Linq.XDocument.Parse("<Window xmlns='http://schemas.microsoft.com/winfx/2006/xaml/presentation'><ProgressBar Value='{Binding Progress, Mode=OneWay}'/></Window>");
            Require(XamlBindingChecks.Inspect(invalid).Any(e => e.Contains("readonly_write")) && XamlBindingChecks.Inspect(valid).Count == 0);
        });
        Check("textbox_readonly_default_two_way_regression_detected", () =>
        {
            var invalid = System.Xml.Linq.XDocument.Parse("<Window xmlns='http://schemas.microsoft.com/winfx/2006/xaml/presentation'><TextBox Text='{Binding TaskId}'/></Window>");
            Require(XamlBindingChecks.Inspect(invalid).Any(e => e.Contains("readonly_write")));
        });
        Check("editor_preserves_one_multiline_prompt", () => Require(InputParser.ParseEditor("第一行\n第二行").Prompts.Single() == "第一行\n第二行"));
        Check("txt_two_records_no_truncation", () => Require(InputParser.ParseText("甲\n乙\n").Prompts.SequenceEqual(new[] { "甲", "乙" })));
        Check("jsonl_supported_shapes", () => Require(InputParser.ParseText("\"one\"\n{\"prompt\":\"two\"}", true).Prompts.SequenceEqual(new[] { "one", "two" })));
        Check("blank_physical_line_rejected", () => Reject(() => InputParser.ParseText("a\n\nb")));
        Check("jsonl_unknown_field_rejected", () => Reject(() => InputParser.ParseText("{\"prompt\":\"a\",\"ignored\":1}", true)));
        Check("malformed_jsonl_reports_line", () =>
        {
            try { InputParser.ParseText("\"good\"\n{bad}", true); throw new InvalidOperationException(); }
            catch (FormatException ex) { Require(ex.Message.Contains("第 2 行")); }
        });
        Check("input_64kib_limit", () => Reject(() => InputParser.ParseEditor(new string('中', 22000))));
        Check("exact_64kib_boundary_accepted", () => Require(InputParser.ParseEditor(new string('a', 65536)).Prompts[0].Length == 65536));
        Check("exact_10000_records_accepted", () => Require(InputParser.ParseText(string.Join('\n', Enumerable.Repeat("a", 10000))).Prompts.Count == 10000));
        Check("execution_parameter_boundaries", () => { Require(InputParser.ParseExecution("1", "1") == (1, 1)); Require(InputParser.ParseExecution("200", "3600") == (200, 3600)); });
        Check("advertised_concurrency_300_boundary_and_legacy_fallback", () =>
        {
            var current = JsonSerializer.Deserialize<HealthInfo>("{\"max_concurrency\":300}", ApiJson.Options)!;
            var legacy = JsonSerializer.Deserialize<HealthInfo>("{}", ApiJson.Options)!;
            Require(ClientTaskPolicy.ConcurrencyLimit(current.MaxConcurrency) == 300 && ClientTaskPolicy.ConcurrencyLimit(legacy.MaxConcurrency) == 200);
            Require(InputParser.ParseExecution("300", "60", current.MaxConcurrency).Concurrency == 300);
            Reject(() => InputParser.ParseExecution("301", "60", current.MaxConcurrency));
            Reject(() => InputParser.ParseExecution("201", "60", legacy.MaxConcurrency));
            Reject(() => InputParser.ParseExecution("201", "60", 200));
            Require(ClientTaskPolicy.ConcurrencyLimit(1000) == 300 && ClientTaskPolicy.ConcurrencyLimit(17) == 17);
        });
        Check("mock_backend_inflight_limit_stays_independent_200", () =>
        {
            var mock = new MockSettingsViewModel { MaxInflight = "200" }; Require(mock.Build().MaxInflight == 200);
            mock.MaxInflight = "201"; Reject(() => mock.Build());
        });
        Check("local_scan_is_bounded_and_rejects_out_of_range", () =>
        {
            Require(LocalModelsViewModel.ParseScan("64", "3") == (64, 3));
            Require(LocalModelsViewModel.ParseScan("1", "0") == (1, 0));
            Reject(() => LocalModelsViewModel.ParseScan("65", "3")); Reject(() => LocalModelsViewModel.ParseScan("64", "4"));
            Reject(() => LocalModelsViewModel.ParseScan("0", "0")); Reject(() => LocalModelsViewModel.ParseScan("64", "-1"));
        });
        Check("weights_or_registered_process_never_imply_model_ready", () =>
        {
            var record = new LocalModelRecord { State = "weights_only", Registered = true }; Require(!record.Ready);
            record.ProcessStarted = true; record.Healthy = true; record.State = "ready"; Require(!record.Ready);
            record.GatewayVerified = true; Require(record.Ready);
        });
        Check("local_model_mutations_respect_parent_activity_lock", () =>
        {
            bool mutable = true;
            using var vm = new LocalModelsViewModel(() => null, () => true, () => mutable, _ => { }, _ => { }, () => Task.CompletedTask);
            vm.Root = "/srv/models"; vm.ContextLength = "2048"; mutable = false;
            vm.Root = "/different"; vm.ContextLength = "9999"; vm.Device = "cuda:8";
            Require(vm.Root == "/srv/models" && vm.ContextLength == "2048" && vm.Device == "cpu" && !vm.ScanCommand.CanExecute(null) && !vm.RegisterCommand.CanExecute(null) && !vm.StartCommand.CanExecute(null) && !vm.StopCommand.CanExecute(null) && !vm.RemoveCommand.CanExecute(null));
        });
        Check("real_tpot_needs_verified_profile_request_samples_and_finite_value", () =>
        {
            var snapshot = new Snapshot { Mode = "real", TokenObservationProfile = "off" };
            var metrics = new MetricSet { Tpot = new Quantiles { Samples = 10, P99Ms = 8, Unit = "ms/token" } };
            Require(!ClientTaskPolicy.HasReliableTpot(snapshot, metrics));
            snapshot.TokenObservationProfile = "visible-logprobs-bytes-v1"; Require(ClientTaskPolicy.HasReliableTpot(snapshot, metrics));
            snapshot.Mode = "replay"; Require(ClientTaskPolicy.HasReliableTpot(snapshot, metrics));
            snapshot.Mode = "mock"; Require(!ClientTaskPolicy.HasReliableTpot(snapshot, metrics)); snapshot.Mode = "real";
            metrics.Tpot.Samples = 0; Require(!ClientTaskPolicy.HasReliableTpot(snapshot, metrics)); metrics.Tpot.Samples = 10;
            metrics.Tpot.P99Ms = null; Require(!ClientTaskPolicy.HasReliableTpot(snapshot, metrics)); metrics.Tpot.P99Ms = double.NaN; Require(!ClientTaskPolicy.HasReliableTpot(snapshot, metrics));
            metrics.Tpot.P99Ms = 8; metrics.Tpot.Unit = "ms/work_unit"; Require(!ClientTaskPolicy.HasReliableTpot(snapshot, metrics));
        });
        Check("active_stop_can_be_sealed_without_performance_valid", () =>
        {
            var report = JsonSerializer.Deserialize<ReportValidity>("{\"accounting_sealed\":true,\"performance_valid\":false,\"diagnostic_report\":false,\"audit_errors\":[],\"unknown_requests\":0,\"control\":{\"outcome\":\"aborted\",\"accounting_complete\":true}}", ApiJson.Options)!;
            string summary = ClientTaskPolicy.DescribeReport(report);
            Require(summary.Contains("已停止并完整归账") && summary.Contains("性能窗口未完成") && summary.Contains("performance_valid=false") && !summary.Contains("归账未封存"));
        });
        Check("ui_scenario_accepts_complete_active_stop_without_changing_performance_result", () =>
        {
            var report = CompletedStopReport();
            Require(ClientTaskPolicy.IsUiScenarioReportValid(report) && report.PerformanceValid == false && report.Control!.PerformanceValid == false);
            report.Control!.Outcome = "completed";
            Require(!ClientTaskPolicy.IsUiScenarioReportValid(report));
            report.PerformanceValid = true; report.Control.PerformanceValid = true;
            Require(ClientTaskPolicy.IsUiScenarioReportValid(report));
        });
        Check("ui_scenario_rejects_audit_errors_unknown_requests_and_incomplete_stop", () =>
        {
            var report = CompletedStopReport(); report.AuditErrors!.Add("missing_terminal");
            Require(!ClientTaskPolicy.IsUiScenarioReportValid(report) && ClientTaskPolicy.DescribeReport(report).Contains("仍有审计问题"));
            report = CompletedStopReport(); report.UnknownRequests = 1; Require(!ClientTaskPolicy.IsUiScenarioReportValid(report));
            report = CompletedStopReport(); report.DiagnosticReport = true; Require(!ClientTaskPolicy.IsUiScenarioReportValid(report));
            report = CompletedStopReport(); report.Control!.GrantedAfterStop = 1; Require(!ClientTaskPolicy.IsUiScenarioReportValid(report));
            report = CompletedStopReport(); report.Control!.OutputsFlushed = false; Require(!ClientTaskPolicy.IsUiScenarioReportValid(report));
            report = CompletedStopReport(); report.Control!.TerminalCount = 14; Require(!ClientTaskPolicy.IsUiScenarioReportValid(report));
            report = CompletedStopReport(); report.Control!.Terminals!["success"] = 14; Require(!ClientTaskPolicy.IsUiScenarioReportValid(report));
            report = CompletedStopReport(); report.Control!.DrainTimedOut = true; Require(!ClientTaskPolicy.IsUiScenarioReportValid(report));
            report = CompletedStopReport(); report.Control!.Errors!.Add("output_close_failed"); Require(!ClientTaskPolicy.IsUiScenarioReportValid(report));
            Require(!ClientTaskPolicy.IsUiScenarioReportValid(new ReportValidity { AccountingSealed = true, PerformanceValid = false }));
        });
        Check("standard_bundle_requires_full_schema_and_strict_utf8", () =>
        {
            string json = "{\"schema\":\"routecache-standard-bundle-v1\",\"key_id\":\"test-key\",\"payload_base64\":\"e30=\",\"signature_base64\":\"test-signature\",\"files\":[]}";
            Require(StandardBundleParser.Parse(Encoding.UTF8.GetBytes(json)) == json);
            Reject(() => StandardBundleParser.Parse(new byte[] { 0xc3, 0x28 }));
            Reject(() => StandardBundleParser.Parse(Encoding.UTF8.GetBytes("{\"schema\":\"other\",\"approvals\":[],\"documents\":{}}")));
            Reject(() => StandardBundleParser.Parse(Encoding.UTF8.GetBytes("{\"schema\":\"routecache-standard-bundle-v1\",\"key_id\":\"test-key\"}")));
            Reject(() => StandardBundleParser.Parse(new byte[StandardBundleParser.MaximumBytes + 1]));
        });
        Check("standard_json_error_preserves_line_location", () =>
        {
            try { StandardBundleParser.Parse(Encoding.UTF8.GetBytes("{\ninvalid}")); throw new InvalidOperationException(); }
            catch (FormatException ex) { Require(ex.Message.Contains("第 2 行")); }
        });
        Check("standard_viewmodel_cannot_import_when_activity_locked", () =>
        {
            using var vm = new StandardViewModel(() => null, () => false, () => false, _ => { }, _ => { });
            Require(!vm.ImportEnabled && !vm.RefreshCommand.CanExecute(null) && vm.ExecutionNotice.Contains("保持拒绝"));
        });
        Check("illegal_concurrency_and_duration_rejected", () =>
        {
            foreach (string concurrency in new[] { "0", "201", "1.5", "", "-1" }) Reject(() => InputParser.ParseExecution(concurrency, "60"));
            foreach (string duration in new[] { "0", "3601", "NaN", "" }) Reject(() => InputParser.ParseExecution("1", duration));
        });
        Check("empty_editor_rejected", () => Reject(() => InputParser.ParseEditor(" \n")));
        Check("invalid_surrogate_rejected", () => Reject(() => InputParser.ParseEditor("\uD800")));
        Check("record_count_limit_no_sampling", () => Reject(() => InputParser.ParseText(string.Join('\n', Enumerable.Repeat("a", 10001)))));
        Check("optional_system_prefix_empty_by_default_no_injection", () => Require(new CreateTaskRequest().SystemPrompt == "" && InputParser.SystemPromptBytes("") == 0));
        Check("system_prefix_64kib_boundary_and_unicode_validation", () =>
        {
            Require(InputParser.SystemPromptBytes(new string('a', 65536)) == 65536);
            Reject(() => InputParser.SystemPromptBytes(new string('a', 65537)));
            Reject(() => InputParser.SystemPromptBytes("\uD800"));
        });
        Check("mock_all_presets_valid", () =>
        {
            var vm = new MockSettingsViewModel();
            foreach (string preset in new[] { "轻量正常服务", "较高首字延迟", "慢速生成", "负载退化" }) { vm.ApplyPreset(preset); Require(vm.Build().Preset == preset); }
        });
        Check("mock_output_bounds", () => { var vm = new MockSettingsViewModel { TokensMin = "80", TokensMax = "20" }; Reject(() => vm.Build()); });
        Check("mock_failure_fraction_sum", () => { var vm = new MockSettingsViewModel { ErrorRate = "0.8", OverloadRate = "0.4" }; Reject(() => vm.Build()); });
        Check("mock_nan_rejected", () => { var vm = new MockSettingsViewModel { BatchSlope = "NaN" }; Reject(() => vm.Build()); });
        Check("metric_snake_case_contract", () =>
        {
            var value = JsonSerializer.Deserialize<Snapshot>("{\"task_id\":\"ci\",\"rolling_60s\":{\"http_429\":7,\"http_503\":3,\"ttft\":{\"p99_ms\":12}}}", ApiJson.Options)!;
            Require(value.Rolling60s.Http429 == 7 && value.Rolling60s.Http503 == 3 && value.Rolling60s.Ttft.P99Ms == 12);
        });
        Check("inflight_request_allows_null_status", () => Require(JsonSerializer.Deserialize<RequestSample>("{\"trace_index\":0,\"status\":null}", ApiJson.Options)!.Status is null));
        Check("interrupted_is_never_completed", () => { var value = new TaskInfo { State = "interrupted" }; Require(!value.IsActive && !value.ReportAvailable && value.StateLabel.Contains("中断")); });
        Check("plaintext_remote_management_rejected", () => Reject(() => { using var api = new AcceptanceApi("http://example.invalid", "test"); }));
        Check("url_embedded_credentials_rejected", () => Reject(() => { using var api = new AcceptanceApi("https://token@example.invalid", "test"); }));
        Check("known_precreation_conflicts_release_pending_configuration", () =>
        {
            foreach (string code in new[] { "standard_not_admitted", "reconciliation_required", "history_capacity", "resource_not_dedicated", "resource_busy", "model_not_ready", "resource_or_plan_error" })
                Require(ClientTaskPolicy.CreationDefinitelyRejected(new ApiException("not created", code, HttpStatusCode.Conflict)));
        });
        Check("unknown_or_idempotency_conflict_retains_pending_identity", () =>
        {
            foreach (string code in new[] { "idempotency_conflict", "unknown_conflict", "" })
                Require(!ClientTaskPolicy.CreationDefinitelyRejected(new ApiException("unknown", code, HttpStatusCode.Conflict)));
            Require(!ClientTaskPolicy.CreationDefinitelyRejected(new ApiException("unknown", "resource_busy", HttpStatusCode.InternalServerError)));
        });
        Check("history_replay_preserves_input_and_binds_source_without_mock", () =>
        {
            var source = new TaskInfo { Id = "closed-failed-source", State = "failed", Mode = "mock" };
            var original = new CreateTaskRequest { Mode = "mock", Kind = "custom", Model = "original-model", Concurrency = 17, DurationSeconds = 23, Inputs = new[] { "line1\nline2", "第二条" }, SystemPrompt = "显式共享\n系统前缀", MockConfig = new MockConfig { Seed = 7 } };
            var replay = ClientTaskPolicy.ReplayRequest(source, original);
            Require(replay.Mode == "replay" && replay.ReplayId == source.Id && replay.MockConfig is null && replay.Model == original.Model && replay.Concurrency == original.Concurrency && replay.DurationSeconds == original.DurationSeconds && replay.Inputs.SequenceEqual(original.Inputs) && replay.SystemPrompt == original.SystemPrompt);
            Require(original.Mode == "mock" && original.MockConfig.Seed == 7 && original.ReplayId is null);
            string json = JsonSerializer.Serialize(replay, ApiJson.Options);
            Require(json.Contains("\"replay_id\":\"closed-failed-source\"") && !json.Contains("mock_config"));
        });
        Check("active_or_unreconciled_history_cannot_be_replayed", () =>
        {
            foreach (string state in new[] { "running", "draining", "interrupted", "queued" })
                Reject(() => ClientTaskPolicy.ReplayRequest(new TaskInfo { Id = "source", State = state }, new CreateTaskRequest()));
            Reject(() => ClientTaskPolicy.ReplayRequest(new TaskInfo { Id = "replay-source", State = "finalized", Mode = "replay" }, new CreateTaskRequest()));
        });
        Check("exportable_diagnostic_report_is_not_marked_valid", () =>
        {
            var report = JsonSerializer.Deserialize<ReportValidity>("{\"accounting_sealed\":false,\"performance_valid\":false,\"diagnostic_report\":true,\"audit_errors\":[\"missing_terminal\"],\"unknown_requests\":7}", ApiJson.Options)!;
            string description = ClientTaskPolicy.DescribeReport(report);
            Require(description.Contains("诊断结果") && description.Contains("accounting_sealed=false") && description.Contains("performance_valid=false") && description.Contains("未知请求 7") && !description.Contains("有效性检查通过"));
        });
        Check("missing_report_validity_remains_unknown", () => Require(ClientTaskPolicy.DescribeReport(new ReportValidity()).Contains("未齐全")));
        Check("default_model_selection_respects_available_mode", () =>
        {
            var all = new[] { new ModelInfo { Id = "a", Mode = "mock" }, new ModelInfo { Id = "b", Mode = "mock" }, new ModelInfo { Id = "real", Mode = "real" } };
            Require(ClientTaskPolicy.ChooseModel(all.Where(m => m.Mode == "mock"), "b", "a")?.Id == "b");
            Require(ClientTaskPolicy.ChooseModel(all.Where(m => m.Mode == "mock"), "real", "a")?.Id == "a");
        });
        Check("server_budget_and_default_model_contract", () =>
        {
            var health = JsonSerializer.Deserialize<HealthInfo>("{\"max_requests\":10000,\"max_trace_bytes\":4194304,\"max_task_bytes\":1073741824}", ApiJson.Options)!;
            var models = JsonSerializer.Deserialize<ItemPage<ModelInfo>>("{\"items\":[],\"default_model_id\":\"default\"}", ApiJson.Options)!;
            Require(health.MaxRequests == 10000 && health.MaxTraceBytes == 4194304 && health.MaxTaskBytes == 1073741824 && models.DefaultModelId == "default");
        });
        Check("all_inputs_fit_server_request_budget_before_create", () =>
        {
            ClientTaskPolicy.ValidateInputBudget(10, 10);
            Reject(() => ClientTaskPolicy.ValidateInputBudget(11, 10));
            ClientTaskPolicy.ValidateInputBudget(10, null);
        });
        Check("discovery_session_is_scoped_to_base_server_and_expiry", () =>
        {
            var reference = new ModelDiscoverySession();
            DateTimeOffset now = DateTimeOffset.Parse("2030-01-01T00:00:00Z");
            reference.Remember("discovery-id", "https://models.invalid/v1", "https://manager.invalid/", now.AddMinutes(10));
            Require(reference.Get("https://models.invalid/v1", "https://manager.invalid/", now) == "discovery-id");
            Require(reference.Get("https://other.invalid/v1", "https://manager.invalid/", now) is null && !reference.HasReference);
            reference.Remember("discovery-id", "https://models.invalid/v1", "https://manager.invalid/", now.AddMinutes(10));
            Require(reference.Get("https://models.invalid/v1", "https://other-manager.invalid/", now) is null);
            reference.Remember("discovery-id", "https://models.invalid/v1", "https://manager.invalid/", now.AddMinutes(10));
            Require(reference.Get("https://models.invalid/v1", "https://manager.invalid/", now.AddMinutes(10)) is null);
        });
        Check("chart_recovery_deduplicates_overlapping_sequences", () =>
        {
            var points = new List<MetricPoint> { new() { Sequence = 1, ElapsedSeconds = 1, SuccessRps = 1 }, new() { Sequence = 2, ElapsedSeconds = 2, SuccessRps = 2 } };
            bool gap = ChartHistory.Merge(points, new PointHistoryPage { SequenceAvailable = true, HistoryAvailable = true, HistoryTruncated = true, Items = [new() { Sequence = 2, ElapsedSeconds = 2, SuccessRps = 3 }, new() { Sequence = 3, ElapsedSeconds = 3, SuccessRps = 4 }] }, true);
            Require(points.Count == 3 && points[1].SuccessRps == 3 && !gap);
            ChartHistory.Append(points, new MetricPoint { Sequence = 3, ElapsedSeconds = 3, SuccessRps = 5 });
            Require(points.Count == 3 && points[^1].SuccessRps == 5);
        });
        Check("chart_missing_retained_window_creates_real_segment_boundary", () =>
        {
            var points = new List<MetricPoint> { new() { Sequence = 1, ElapsedSeconds = 1 } };
            ChartHistory.Merge(points, new PointHistoryPage { SequenceAvailable = true, HistoryAvailable = true, GapBeforeFirst = true, Items = [new() { Sequence = 100, ElapsedSeconds = 100 }, new() { Sequence = 101, ElapsedSeconds = 101 }] }, true);
            Require(points.Count == 3 && points[1].GapBefore && !points[2].GapBefore && ChartHistory.IsBoundaryGap(points[0], points[1]));
        });
        Check("legacy_chart_recovery_keeps_unknown_boundary_and_capacity", () =>
        {
            var points = new List<MetricPoint> { new() { ElapsedSeconds = 1 } };
            ChartHistory.Merge(points, new PointHistoryPage { SequenceAvailable = false, HistoryAvailable = true, Items = [new() { ElapsedSeconds = 1 }, new() { ElapsedSeconds = 2 }] }, true);
            Require(points.Count == 2 && points[^1].GapBefore);
            for (int i = 3; i <= 3610; i++) ChartHistory.Append(points, new MetricPoint { ElapsedSeconds = i });
            Require(points.Count == ChartHistory.Capacity && points[^1].ElapsedSeconds == 3610);
        });
        Check("chart_observation_time_jump_is_not_joined", () =>
        {
            var points = new List<MetricPoint> { new() { Sequence = 1, ElapsedSeconds = 1 } };
            Require(ChartHistory.Append(points, new MetricPoint { Sequence = 2, ElapsedSeconds = 5 }) && points[^1].GapBefore);
        });
        string temporaryRoot = Path.Combine(Path.GetTempPath(), "routecache-desktop-check-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(temporaryRoot);
        try
        {
            await CheckAsync("connection_a_verified_then_b_failure_forbids_create_on_a", async () =>
            {
                var a = new FakeManagerHandler(); var b = new FakeManagerHandler { FailHealth = true };
                using var connection = new ManagementConnection((url, token) => new AcceptanceApi(url, token, url.Contains("manager-a") ? a : b));
                await connection.ConnectAsync("https://manager-a.invalid/", "ci-management-token");
                Require(connection.VerifiedTarget == "https://manager-a.invalid/");
                connection.Invalidate();
                try { await connection.ConnectAsync("https://manager-b.invalid/", "ci-management-token"); throw new InvalidOperationException(); }
                catch (HttpRequestException) { }
                Require(connection.Api is null && connection.VerifiedTarget is null);
                try { await connection.CreateAsync("{}", "never-send"); throw new InvalidOperationException(); }
                catch (FormatException) { }
                Require(a.CreateAttempts == 0 && b.CreateAttempts == 0);
            });
            await CheckAsync("viewmodel_edit_b_and_failed_connect_never_uses_verified_a", async () =>
            {
                var a = new FakeManagerHandler(); var b = new FakeManagerHandler { FailHealth = true };
                var connection = new ManagementConnection((url, token) => new AcceptanceApi(url, token, url.Contains("manager-a") ? a : b));
                var localStore = new SessionStore(Path.Combine(temporaryRoot, "connection-target.dpapi"));
                localStore.Save(new LocalSession { ServerUrl = "https://manager-a.invalid/", ManagementToken = "ci-management-token" });
                using var vm = new MainViewModel(localStore, connection);
                await vm.ConnectAsync();
                Require(vm.Connected && vm.ActualConnectedTarget.Contains("manager-a.invalid"));
                vm.ServerUrl = "https://manager-b.invalid/";
                Require(!vm.Connected && !vm.StartCommand.CanExecute(null) && connection.Api is null);
                try { await vm.ConnectAsync(); throw new InvalidOperationException(); } catch (HttpRequestException) { }
                vm.StartCommand.Execute(null);
                Require(!vm.Connected && connection.Api is null && !vm.StartCommand.CanExecute(null) && a.CreateAttempts == 0 && b.CreateAttempts == 0 && !vm.ActualConnectedTarget.Contains("manager-a.invalid"));
            });
            await CheckAsync("editing_management_token_invalidates_verified_client_immediately", async () =>
            {
                var handler = new FakeManagerHandler();
                var connection = new ManagementConnection((url, token) => new AcceptanceApi(url, token, handler));
                var localStore = new SessionStore(Path.Combine(temporaryRoot, "connection-token.dpapi"));
                localStore.Save(new LocalSession { ServerUrl = "https://manager-a.invalid/", ManagementToken = "ci-management-token" });
                using var vm = new MainViewModel(localStore, connection);
                await vm.ConnectAsync(); vm.Token = "new-unverified-token";
                Require(!vm.Connected && connection.Api is null && !vm.StartCommand.CanExecute(null) && handler.CreateAttempts == 0);
            });
            await CheckAsync("viewmodel_refreshes_concurrency_capability_before_pending_or_create", async () =>
            {
                foreach (var testCase in new[] { (Mode: "mock", Advertised: 0, AtStart: 0, Input: "201", Creates: false), (Mode: "mock", Advertised: 300, AtStart: 300, Input: "201", Creates: false), (Mode: "mock", Advertised: 300, AtStart: 300, Input: "200", Creates: true), (Mode: "real", Advertised: 300, AtStart: 200, Input: "300", Creates: false), (Mode: "real", Advertised: 300, AtStart: 300, Input: "301", Creates: false), (Mode: "real", Advertised: 300, AtStart: 300, Input: "300", Creates: true) })
                {
                    var handler = new FakeManagerHandler { MaxConcurrency = testCase.Advertised, RealEnabled = testCase.Mode == "real" };
                    var connection = new ManagementConnection((url, token) => new AcceptanceApi(url, token, handler));
                    string file = Path.Combine(temporaryRoot, "capability-" + testCase.Mode + "-" + testCase.Advertised + "-" + testCase.AtStart + "-" + testCase.Input + ".dpapi");
                    var localStore = new SessionStore(file);
                    localStore.Save(new LocalSession { ServerUrl = "https://manager.invalid/", ManagementToken = "ci-management-token" });
                    using var vm = new MainViewModel(localStore, connection);
                    await vm.ConnectAsync();
                    vm.SelectedMode = vm.Modes.Single(m => m.Value == testCase.Mode); vm.SelectedModel = new ModelInfo { Id = testCase.Mode, Mode = testCase.Mode };
                    vm.InputText = "CI capability boundary"; vm.Concurrency = testCase.Input;
                    handler.MaxConcurrency = testCase.AtStart;
                    await ExecuteAsync(vm.StartCommand, vm);
                    var saved = localStore.Load();
                    Require(handler.HealthReads == 2 && handler.CreateAttempts == (testCase.Creates ? 1 : 0) && vm.PendingCreate == testCase.Creates);
                    Require((saved.PendingKey is not null) == testCase.Creates && (saved.PendingRequestJson is not null) == testCase.Creates);
                    if (testCase.Creates)
                    {
                        using var body = JsonDocument.Parse(handler.Bodies.Single());
                        Require(body.RootElement.GetProperty("concurrency").GetInt32() == int.Parse(testCase.Input));
                        if (testCase.Mode == "mock") Require(body.RootElement.GetProperty("mock_config").GetProperty("max_inflight").GetInt32() == 200);
                    }
                    File.Delete(file);
                }
            });
            await CheckAsync("pending_and_active_tasks_lock_all_configuration_inputs", async () =>
            {
                foreach (bool pending in new[] { false, true })
                {
                    string file = Path.Combine(temporaryRoot, pending ? "locked-pending.dpapi" : "locked-active.dpapi");
                    var localStore = new SessionStore(file);
                    localStore.Save(new LocalSession { ManagementToken = "ci-original", PendingKey = pending ? "unconfirmed-key" : null, PendingRequestJson = pending ? "{}" : null });
                    using var vm = new MainViewModel(localStore, new ManagementConnection());
                    if (!pending) vm.SetTask(new TaskInfo { Id = "owned-task", State = "running", Mode = "mock" });
                    string server = vm.ServerUrl, token = vm.Token, input = vm.InputText, c = vm.Concurrency, d = vm.Duration, seed = vm.Mock.Seed;
                    vm.ServerUrl = "https://other.invalid/"; vm.Token = "replacement"; vm.InputText = "mutated"; vm.SystemPrompt = "mutated"; vm.Concurrency = "200"; vm.Duration = "3600";
                    vm.SelectedMode = vm.Modes[1]; vm.SelectedKind = vm.Kinds[1]; vm.SelectedMockPreset = vm.MockPresets[2]; vm.Mock.Seed = "7"; vm.Mock.ApplyPreset("负载退化");
                    vm.ValidateInput(); await vm.ImportAsync(Path.Combine(temporaryRoot, "must-not-read.txt"));
                    Require(vm.ServerUrl == server && vm.Token == token && vm.InputText == input && vm.SystemPrompt == "" && vm.Concurrency == c && vm.Duration == d && vm.Mock.Seed == seed && vm.SelectedMode.Value == "real" && vm.SelectedKind.Value == "custom");
                    Require(!vm.EditorEnabled && !vm.ConfigurationEnabled && !vm.ConnectionSettingsEnabled && !vm.ValidateInputCommand.CanExecute(null) && !vm.ClearImportCommand.CanExecute(null));
                }
            });
            await CheckAsync("strict_utf8_error_has_byte_position", async () =>
            {
                string file = Path.Combine(temporaryRoot, "invalid.txt");
                await File.WriteAllBytesAsync(file, new byte[] { 0x41, 0xC3, 0x28 });
                try { await InputParser.ReadFileAsync(file); throw new InvalidOperationException(); }
                catch (FormatException ex) { Require(ex.Message.Contains("字节位置")); }
            });
            Check("dpapi_restores_pending_identity_without_plaintext", () =>
            {
                string file = Path.Combine(temporaryRoot, "pending.dpapi");
                var store = new SessionStore(file);
                var source = new LocalSession { ManagementToken = "ci-only-secret", PendingKey = "stable-request-identity", PendingRequestJson = "{\"inputs\":[\"private content\"]}" };
                store.Save(source); var restored = store.Load();
                Require(restored.PendingKey == source.PendingKey && restored.PendingRequestJson == source.PendingRequestJson && restored.ManagementToken == source.ManagementToken);
                string encrypted = Encoding.UTF8.GetString(File.ReadAllBytes(file));
                Require(!encrypted.Contains("ci-only-secret") && !encrypted.Contains("private content"));
            });
            await CheckAsync("create_lost_response_recovers_same_idempotency_identity", async () =>
            {
                var handler = new FakeManagerHandler();
                using var api = new AcceptanceApi("https://manager.invalid/", "ci-management-token", handler);
                const string json = "{\"mode\":\"mock\",\"kind\":\"custom\",\"model\":\"mock\",\"concurrency\":1,\"duration_seconds\":1,\"inputs\":[\"hello\"]}";
                try { await api.CreateAsync(json, "one-key"); throw new InvalidOperationException(); }
                catch (HttpRequestException) { }
                TaskInfo restored = await api.CreateAsync(json, "one-key");
                Require(restored.Id == "accepted-task" && handler.AcceptedTasks == 1 && handler.CreateAttempts == 2 && handler.Bodies.Distinct().Count() == 1);
                await api.TaskAsync(restored.Id);
                await foreach (var snapshot in api.SubscribeAsync(restored.Id, 9, CancellationToken.None)) { Require(snapshot.TaskId == restored.Id); break; }
                Require(handler.CreateAttempts == 2 && handler.LastEventId == "9" && handler.AllAuthenticated);
            });
            await CheckAsync("configuration_api_preserves_full_multiline_history_for_new_request", async () =>
            {
                var handler = new FakeManagerHandler();
                using var api = new AcceptanceApi("https://manager.invalid/", "ci-management-token", handler);
                CreateTaskRequest original = await api.ConfigurationAsync("closed-source");
                Require(original.Mode == "mock" && original.Model == "original-model" && original.Inputs.SequenceEqual(new[] { "line1\nline2", "第二条" }) && original.SystemPrompt == "显式共享前缀");
                CreateTaskRequest replay = ClientTaskPolicy.ReplayRequest(new TaskInfo { Id = "closed-source", State = "finalized" }, original);
                Require(replay.ReplayId == "closed-source" && replay.Inputs.SequenceEqual(original.Inputs) && replay.SystemPrompt == original.SystemPrompt && handler.CreateAttempts == 0 && handler.AllAuthenticated);
            });
            await CheckAsync("manual_model_registration_forwards_discovery_id_without_resending_key", async () =>
            {
                var handler = new FakeManagerHandler { DiscoveryAvailable = false };
                using var api = new AcceptanceApi("https://manager.invalid/", "ci-management-token", handler);
                var discovery = await api.DiscoverAsync("https://models.invalid/v1", "ci-upstream-key");
                Require(!discovery.DiscoveryAvailable && discovery.DiscoveryId == "server-credential-reference" && discovery.SessionExpiresAt is not null);
                await api.RegisterAsync("https://models.invalid/v1", "", "manual-model", discoveryId: discovery.DiscoveryId);
                using var body = JsonDocument.Parse(handler.ModelRegistrationBody!);
                Require(body.RootElement.GetProperty("discovery_id").GetString() == discovery.DiscoveryId && body.RootElement.GetProperty("api_key").GetString() == "" && body.RootElement.GetProperty("model_id").GetString() == "manual-model");
                Require(!handler.ModelRegistrationBody!.Contains("ci-upstream-key") && handler.AllAuthenticated);
            });
            await CheckAsync("explicit_new_model_key_omits_discovery_reference", async () =>
            {
                var handler = new FakeManagerHandler();
                using var api = new AcceptanceApi("https://manager.invalid/", "ci-management-token", handler);
                await api.RegisterAsync("https://models.invalid/v1", "ci-replacement-key", "manual-model");
                using var body = JsonDocument.Parse(handler.ModelRegistrationBody!);
                Require(!body.RootElement.TryGetProperty("discovery_id", out _) && body.RootElement.GetProperty("api_key").GetString() == "ci-replacement-key");
            });
            await CheckAsync("point_recovery_forwards_bounded_cursor_and_preserves_range_metadata", async () =>
            {
                var handler = new FakeManagerHandler();
                using var api = new AcceptanceApi("https://manager.invalid/", "ci-management-token", handler);
                var page = await api.PointsAsync("accepted-task", afterSequence: 7);
                Require(handler.PointsQuery!.Contains("limit=3600") && handler.PointsQuery.Contains("after_sequence=7"));
                Require(page.TaskId == "accepted-task" && page.SequenceAvailable && page.HistoryAvailable && page.SnapshotSequence == 10 && page.NewestRetainedSequence == 9 && page.Items.Single().Sequence == 9);
            });
            await CheckAsync("local_model_api_preserves_server_paths_devices_and_204_remove", async () =>
            {
                var handler = new FakeLocalModelHandler();
                using var api = new AcceptanceApi("https://manager.invalid/", "ci-management-token", handler);
                var hardware = await api.HardwareAsync(); Require(hardware.Cpu.LogicalCores == 8 && hardware.Memory.AvailableBytes == 4096 && hardware.ModelRoots.Single() == "/srv/model root");
                var scanned = await api.ScanLocalModelsAsync("/srv/model root", 64, 3); Require(scanned.Items.Single().Path == "/srv/model root/test.gguf" && !scanned.Truncated);
                var registered = await api.RegisterLocalModelAsync(new() { CandidateId = "candidate", Path = scanned.Items[0].Path, DisplayName = "本地测试", Purpose = "generation", EngineId = "llama-cpu", Device = "cpu", ContextLength = 2048 });
                Require(!registered.Ready && registered.Registered && !registered.ProcessStarted);
                var started = await api.StartLocalModelAsync(registered.Id); Require(started.State == "starting" && !started.Ready);
                await api.StopLocalModelAsync(registered.Id); await api.RemoveLocalModelAsync(registered.Id);
                var logs = await api.LocalModelLogsAsync(registered.Id, "opaque/cursor 1"); Require(logs.NextCursor == "next" && logs.Lines.Single() == "safe log");
                using var body = JsonDocument.Parse(handler.RegisterBody!);
                Require(body.RootElement.GetProperty("candidate_id").GetString() == "candidate" && body.RootElement.GetProperty("path").GetString() == scanned.Items[0].Path && body.RootElement.GetProperty("engine_id").GetString() == "llama-cpu" && body.RootElement.GetProperty("device").GetString() == "cpu");
                using var scan = JsonDocument.Parse(handler.ScanBody!);
                Require(scan.RootElement.GetProperty("max_depth").GetInt32() == 3 && scan.RootElement.GetProperty("limit").GetInt32() == 64 && handler.Deleted && handler.LogQuery == "?cursor=opaque%2Fcursor%201" && handler.AllAuthenticated);
            });
            await CheckAsync("local_model_logs_ignore_late_response_after_selection_or_connection_change", async () =>
            {
                foreach (bool reset in new[] { false, true })
                {
                    var handler = new FakeLocalModelHandler { DelayedLogs = new(TaskCreationOptions.RunContinuationsAsynchronously) };
                    using var api = new AcceptanceApi("https://manager.invalid/", "ci-management-token", handler);
                    AcceptanceApi? current = api;
                    var finished = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    Exception? error = null;
                    using var vm = new LocalModelsViewModel(() => current, () => true, () => true, busy => { if (!busy) finished.TrySetResult(); }, ex => error = ex, () => Task.CompletedTask);
                    vm.SelectedRecord = new() { Id = "model-a" };
                    vm.LogsCommand.Execute(null);
                    await handler.LogsStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
                    if (reset) { current = null; vm.Reset(); }
                    else vm.SelectedRecord = new() { Id = "model-b" };
                    handler.DelayedLogs.SetResult(new(HttpStatusCode.OK) { Content = new StringContent("{\"lines\":[\"stale model-a log\"],\"next_cursor\":\"stale-a-cursor\"}", Encoding.UTF8, "application/json") });
                    await finished.Task.WaitAsync(TimeSpan.FromSeconds(5));
                    Require(error is null && !vm.Logs.Contains("stale model-a log"));
                    if (!reset)
                    {
                        finished = new(TaskCreationOptions.RunContinuationsAsynchronously);
                        handler.DelayedLogs = null; vm.LogsCommand.Execute(null);
                        await finished.Task.WaitAsync(TimeSpan.FromSeconds(5));
                        Require(handler.LogQuery == "" && vm.Logs == "safe log");
                    }
                }
            });
            await CheckAsync("local_model_null_resource_collections_are_a_complete_unconfigured_page", async () =>
            {
                var handler = new FakeLocalModelHandler { NullResourceCollections = true };
                using var api = new AcceptanceApi("https://manager.invalid/", "ci-management-token", handler);
                var finished = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                Exception? error = null;
                using var vm = new LocalModelsViewModel(() => api, () => true, () => true, busy => { if (!busy) finished.TrySetResult(); }, ex => error = ex, () => Task.CompletedTask);
                vm.RefreshCommand.Execute(null);
                await finished.Task.WaitAsync(TimeSpan.FromSeconds(5));
                Require(error is null && vm.LastRefreshSucceeded && vm.ModelRoots.Count == 0 && vm.Engines.Count == 0 && vm.Records.Count == 0 && vm.ModelAvailability.Contains("尚未配置") && vm.HardwareDetails.Contains("未提供 GPU"));
            });
            await CheckAsync("local_model_refresh_of_same_identity_preserves_logs_and_cursor", async () =>
            {
                var handler = new FakeLocalModelHandler();
                using var api = new AcceptanceApi("https://manager.invalid/", "ci-management-token", handler);
                TaskCompletionSource? finished = null;
                Exception? error = null;
                using var vm = new LocalModelsViewModel(() => api, () => true, () => true, busy => { if (!busy) finished?.TrySetResult(); }, ex => error = ex, () => Task.CompletedTask);
                async Task RunAsync(AsyncCommand command)
                {
                    finished = new(TaskCreationOptions.RunContinuationsAsynchronously);
                    command.Execute(null);
                    await finished.Task.WaitAsync(TimeSpan.FromSeconds(5));
                    Require(error is null);
                }
                vm.SelectedRecord = new() { Id = "model-a" };
                await RunAsync(vm.LogsCommand); Require(vm.Logs == "safe log");
                await RunAsync(vm.RefreshCommand); Require(vm.SelectedRecord?.Id == "model-a" && vm.Logs == "safe log");
                await RunAsync(vm.LogsCommand); Require(handler.LogQuery == "?cursor=next" && vm.Logs == "safe log\nsafe log");
            });
            await CheckAsync("standard_import_forwards_entire_bundle_and_preserves_blockers", async () =>
            {
                var handler = new FakeLocalModelHandler();
                using var api = new AcceptanceApi("https://manager.invalid/", "ci-management-token", handler);
                var capability = await api.StandardCapabilitiesAsync();
                Require(capability.ImportSupported && !capability.StartEnabled && capability.SignatureScheme == "Ed25519" && capability.Blockers.Contains("no independent approval"));
                string json = "{\"schema\":\"routecache-standard-bundle-v1\",\"key_id\":\"test-key\",\"payload_base64\":\"e30=\",\"signature_base64\":\"test-signature\",\"files\":[{\"name\":\"inputs.jsonl\",\"content_base64\":\"e30=\"}]}";
                var imported = await api.ImportStandardAsync(StandardBundleParser.Parse(Encoding.UTF8.GetBytes(json)));
                var history = await api.StandardApprovalsAsync();
                Require(handler.StandardBundle == json && imported.State == "blocked" && imported.Blockers.Contains("missing trusted approval") && history.Items.Single().Id == imported.Id && handler.AllAuthenticated);
            });
            await CheckAsync("standard_execute_recovers_same_identity_and_keeps_null_runner_validity", async () =>
            {
                var handler = new FakeLocalModelHandler { StandardAdmitted = true, LoseStandardResponse = true };
                using var api = new AcceptanceApi("https://manager.invalid/", "ci-management-token", handler);
                var session = new LocalSession();
                using var vm = new StandardViewModel(() => api, () => true, () => true, _ => { }, _ => { }, session: session);
                await vm.RefreshAsync(); Require(vm.ExecuteEnabled);
                try { await vm.ExecuteAsync(); throw new InvalidOperationException(); } catch (HttpRequestException) { }
                string? key = session.StandardPendingKey; Require(key is not null && vm.HasPendingExecution);
                await vm.ExecuteAsync();
                Require(!vm.HasPendingExecution && session.StandardRunId == "standard-run" && handler.StandardKeys.Count == 2 && handler.StandardKeys.All(k => k == key) && vm.RunValidity.Contains("validity=null") && !vm.RunValidity.Contains("validity=true"));
                handler.StandardAdmitted = false;
                try { await vm.ExecuteAsync(); throw new InvalidOperationException(); } catch (FormatException) { }
                Require(handler.StandardKeys.Count == 2 && !vm.HasPendingExecution);
            });
        }
        finally
        {
            // Only exact files created by this check in its unique temporary directory.
            try
            {
                foreach (string name in new[] { "invalid.txt", "pending.dpapi", "pending.dpapi.new", "locked-pending.dpapi", "locked-active.dpapi", "connection-target.dpapi", "connection-token.dpapi" }) { string file = Path.Combine(temporaryRoot, name); if (File.Exists(file)) File.Delete(file); }
                Directory.Delete(temporaryRoot, false);
            }
            catch (Exception ex)
            {
                failures++;
                results.Add(new { name = "owned_temporary_cleanup", passed = false, error = ex.GetType().Name, diagnostic = CheckDiagnostics.Describe(ex, "owned_temporary_cleanup") });
            }
        }
        completed = true;
        }
        catch (Exception ex)
        {
            failures++;
            results.Add(new { name = "self_check_fatal", passed = false, error = ex.GetType().Name, diagnostic = CheckDiagnostics.Describe(ex, lastCheck) });
        }
        finally
        {
            try
            {
                CheckDiagnostics.Write(output, new { version = "0.3.0", scope = "pure-client-contract-checks", completed, status = completed ? "complete" : "fatal", failures, last_check = lastCheck, checks = results, interactive_ui_verified = false, e2e_verified = false });
                reportWritten = true;
            }
            catch (Exception ex) { failures++; CheckDiagnostics.TryWriteFatal(output, ex, "write_final_receipt"); }
        }
        return completed && reportWritten && failures == 0 ? 0 : 1;
    }

    private static ReportValidity CompletedStopReport() => JsonSerializer.Deserialize<ReportValidity>("""
        {"accounting_sealed":true,"performance_valid":false,"diagnostic_report":false,"audit_errors":[],"unknown_requests":0,
         "control":{"state":"FINALIZED","outcome":"aborted","performance_valid":false,"accounting_complete":true,
         "outputs_flushed":true,"control_accepted":true,"drain_timed_out":false,"planned":10000,"not_dispatched":9985,
         "granted":15,"terminal_count":15,"granted_after_stop":0,"terminals":{"success":15},"errors":[]}}
        """, ApiJson.Options)!;

    private static async Task ExecuteAsync(AsyncCommand command, MainViewModel vm)
    {
        var finished = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        void Changed(object? sender, System.ComponentModel.PropertyChangedEventArgs e) { if (e.PropertyName == nameof(vm.Busy) && !vm.Busy) finished.TrySetResult(); }
        vm.PropertyChanged += Changed;
        try
        {
            if (!command.CanExecute(null)) throw new InvalidOperationException("Expected an enabled command.");
            command.Execute(null);
            await finished.Task.WaitAsync(TimeSpan.FromSeconds(5));
        }
        finally { vm.PropertyChanged -= Changed; }
    }

    private sealed class FakeManagerHandler : HttpMessageHandler
    {
        public int AcceptedTasks { get; private set; }
        public int CreateAttempts { get; private set; }
        public bool AllAuthenticated { get; private set; } = true;
        public string? LastEventId { get; private set; }
        public List<string> Bodies { get; } = [];
        public bool DiscoveryAvailable { get; set; } = true;
        public bool FailHealth { get; set; }
        public int MaxConcurrency { get; set; }
        public bool RealEnabled { get; set; }
        public int HealthReads { get; private set; }
        public string? ModelRegistrationBody { get; private set; }
        public string? PointsQuery { get; private set; }
        private readonly HashSet<string> acceptedKeys = [];
        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            AllAuthenticated &= request.Headers.Authorization?.ToString() == "Bearer ci-management-token";
            if (request.Method == HttpMethod.Get && request.RequestUri!.AbsolutePath.EndsWith("/health"))
            {
                HealthReads++;
                if (FailHealth) throw new HttpRequestException("simulated manager health failure");
                return Json("{\"version\":\"0.3.0\",\"status\":\"ok\",\"server_mode\":\"dedicated\",\"mock_available\":true,\"real_start_enabled\":" + (RealEnabled ? "true" : "false") + (MaxConcurrency > 0 ? ",\"max_concurrency\":" + MaxConcurrency : "") + "}");
            }
            if (request.Method == HttpMethod.Post && request.RequestUri!.AbsolutePath.EndsWith("/tasks"))
            {
                string key = request.Headers.GetValues("Idempotency-Key").Single();
                Bodies.Add(await request.Content!.ReadAsStringAsync(cancellationToken)); CreateAttempts++;
                if (acceptedKeys.Add(key)) AcceptedTasks++;
                if (CreateAttempts == 1) throw new HttpRequestException("simulated response loss after acceptance");
                return Json("{\"id\":\"accepted-task\",\"state\":\"running\",\"mode\":\"mock\"}");
            }
            if (request.Method == HttpMethod.Post && request.RequestUri!.AbsolutePath.EndsWith("/model-connections/discover"))
                return Json(JsonSerializer.Serialize(new { items = Array.Empty<object>(), discovery_available = DiscoveryAvailable, discovery_id = "server-credential-reference", session_expires_at = DateTimeOffset.UtcNow.AddMinutes(10) }));
            if (request.Method == HttpMethod.Post && request.RequestUri!.AbsolutePath.EndsWith("/model-connections"))
            {
                ModelRegistrationBody = await request.Content!.ReadAsStringAsync(cancellationToken);
                return Json("{\"id\":\"manual-model\",\"status\":\"ready\",\"message\":\"verified\"}");
            }
            if (request.Method == HttpMethod.Get && request.RequestUri!.AbsolutePath.EndsWith("/events"))
            {
                LastEventId = request.Headers.GetValues("Last-Event-ID").Single();
                return new HttpResponseMessage(HttpStatusCode.OK) { Content = new StringContent("id: 10\nevent: snapshot\ndata: {\"task_id\":\"accepted-task\",\"sequence\":10,\"state\":\"running\"}\n\n", Encoding.UTF8, "text/event-stream") };
            }
            if (request.Method == HttpMethod.Get && request.RequestUri!.AbsolutePath.EndsWith("/configuration"))
                return Json("{\"mode\":\"mock\",\"kind\":\"custom\",\"model\":\"original-model\",\"concurrency\":17,\"duration_seconds\":23,\"inputs\":[\"line1\\nline2\",\"第二条\"],\"system_prompt\":\"显式共享前缀\",\"mock_config\":{\"seed\":7}}");
            if (request.Method == HttpMethod.Get && request.RequestUri!.AbsolutePath.EndsWith("/points"))
            {
                PointsQuery = request.RequestUri.Query;
                return Json("{\"task_id\":\"accepted-task\",\"items\":[{\"sequence\":9,\"elapsed_seconds\":9,\"gap_before\":false}],\"snapshot_sequence\":10,\"oldest_retained_sequence\":1,\"newest_retained_sequence\":9,\"sequence_available\":true,\"history_available\":true,\"history_truncated\":false,\"gap_before_first\":false}");
            }
            if (request.Method == HttpMethod.Get) return Json("{\"id\":\"accepted-task\",\"state\":\"running\",\"mode\":\"mock\"}");
            throw new InvalidOperationException("observer attempted a mutation");
        }
        private static HttpResponseMessage Json(string text) => new(HttpStatusCode.OK) { Content = new StringContent(text, Encoding.UTF8, "application/json") };
    }

    private sealed class FakeLocalModelHandler : HttpMessageHandler
    {
        public bool NullResourceCollections { get; set; }
        public bool StandardAdmitted { get; set; }
        public bool LoseStandardResponse { get; set; }
        public List<string> StandardKeys { get; } = [];
        public TaskCompletionSource<HttpResponseMessage>? DelayedLogs { get; set; }
        public TaskCompletionSource LogsStarted { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public string? ScanBody { get; private set; }
        public string? RegisterBody { get; private set; }
        public string? LogQuery { get; private set; }
        public string? StandardBundle { get; private set; }
        public bool Deleted { get; private set; }
        public bool AllAuthenticated { get; private set; } = true;
        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            AllAuthenticated &= request.Headers.Authorization?.ToString() == "Bearer ci-management-token";
            string path = request.RequestUri!.AbsolutePath;
            if (request.Method == HttpMethod.Get && path.EndsWith("/standard/capabilities")) return Json(JsonSerializer.Serialize(new { signature_scheme = "Ed25519", approval_schema = "routecache-standard-approval-v1", bundle_schema = "routecache-standard-bundle-v1", import_supported = true, deployment_authorized = StandardAdmitted, start_enabled = StandardAdmitted, trusted_key_ids = Array.Empty<string>(), confirmed = Array.Empty<string>(), tentative = Array.Empty<string>(), blockers = new[] { "no independent approval" } }));
            if (request.Method == HttpMethod.Get && path.EndsWith("/standard/runs")) return Json("{\"items\":[]}");
            if (request.Method == HttpMethod.Post && path.EndsWith("/execute"))
            {
                if (await request.Content!.ReadAsStringAsync(cancellationToken) != "{}") throw new InvalidOperationException("Standard execution must not carry custom input.");
                StandardKeys.Add(request.Headers.GetValues("Idempotency-Key").Single());
                if (LoseStandardResponse && StandardKeys.Count == 1) throw new HttpRequestException("simulated standard response loss");
                return Json("{\"id\":\"standard-run\",\"approval_id\":\"approval-bundle\",\"state\":\"interrupted\",\"material_verified\":true,\"deployment_authorized\":true,\"accounting_sealed\":false,\"validity\":null,\"verdict\":\"\"}");
            }
            if (request.Method == HttpMethod.Post && path.EndsWith("/standard/import"))
            {
                StandardBundle = await request.Content!.ReadAsStringAsync(cancellationToken);
                return Json("{\"id\":\"approval-bundle\",\"state\":\"blocked\",\"confirmed\":[],\"tentative\":[],\"blockers\":[\"missing trusted approval\"],\"windows\":[]}");
            }
            if (request.Method == HttpMethod.Get && path.EndsWith("/standard/approvals")) return StandardAdmitted ? Json("{\"items\":[{\"id\":\"approval-bundle\",\"state\":\"verified\",\"execution_admitted\":true}]}") : Json("{\"items\":[{\"id\":\"approval-bundle\",\"state\":\"blocked\",\"blockers\":[\"missing trusted approval\"]}]}");
            if (request.Method == HttpMethod.Get && path.EndsWith("/hardware")) return NullResourceCollections ? Json("{\"os\":\"windows\",\"architecture\":\"amd64\",\"cpu\":{\"logical_cores\":2},\"memory\":null,\"gpu_detection\":null,\"model_roots\":null,\"gpus\":null,\"supported_engines\":null,\"notes\":null}") : Json("{\"os\":\"linux\",\"architecture\":\"amd64\",\"cpu\":{\"logical_cores\":8},\"memory\":{\"total_bytes\":8192,\"available_bytes\":4096},\"model_roots\":[\"/srv/model root\"],\"gpus\":[],\"supported_engines\":[]}");
            if (request.Method == HttpMethod.Get && path.EndsWith("/local-models")) return NullResourceCollections ? Json("{\"items\":null,\"model_roots\":null,\"engines\":null}") : Json("{\"items\":[{\"id\":\"model-a\",\"state\":\"registered\",\"registered\":true}],\"model_roots\":[],\"engines\":[]}");
            if (request.Method == HttpMethod.Post && path.EndsWith("/scan"))
            {
                ScanBody = await request.Content!.ReadAsStringAsync(cancellationToken);
                return Json("{\"items\":[{\"id\":\"candidate\",\"path\":\"/srv/model root/test.gguf\",\"supported\":true,\"state\":\"weights_only\"}],\"errors\":[],\"scanned_entries\":1,\"truncated\":false}");
            }
            if (request.Method == HttpMethod.Post && path.EndsWith("/register"))
            {
                RegisterBody = await request.Content!.ReadAsStringAsync(cancellationToken);
                return Json("{\"id\":\"model /id\",\"state\":\"registered\",\"registered\":true,\"process_started\":false}");
            }
            if (request.Method == HttpMethod.Post && path.EndsWith("/start")) return Json("{\"id\":\"model /id\",\"state\":\"starting\",\"registered\":true}", HttpStatusCode.Accepted);
            if (request.Method == HttpMethod.Post && path.EndsWith("/stop")) return Json("{\"id\":\"model /id\",\"state\":\"stopped\",\"registered\":true}");
            if (request.Method == HttpMethod.Delete) { Deleted = true; return new(HttpStatusCode.NoContent); }
            if (request.Method == HttpMethod.Get && path.EndsWith("/logs"))
            {
                LogQuery = request.RequestUri.Query; LogsStarted.TrySetResult();
                return DelayedLogs is null ? Json("{\"lines\":[\"safe log\"],\"next_cursor\":\"next\",\"truncated\":false}") : await DelayedLogs.Task;
            }
            throw new InvalidOperationException("Unexpected local model endpoint.");
        }
        private static HttpResponseMessage Json(string body, HttpStatusCode status = HttpStatusCode.OK) => new(status) { Content = new StringContent(body, Encoding.UTF8, "application/json") };
    }
    private sealed class MockDemoContractHandler : HttpMessageHandler
    {
        public string Path { get; private set; } = "";
        public string Body { get; private set; } = "";
        public bool Authenticated { get; private set; }
        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken ct)
        {
            Path = request.RequestUri!.AbsolutePath; Body = await request.Content!.ReadAsStringAsync(ct); Authenticated = request.Headers.Authorization?.ToString() == "Bearer ci-management-token";
            const string json = """{"normalized_request":{"mode":"mock","mock_demo":{"path":"direct"}},"plan":{"planned":2,"entries":[{"index":0,"kind":"NEW","identity_index":0},{"index":1,"kind":"REPEAT","identity_index":0}]},"formal_acceptance":false}""";
            return new(HttpStatusCode.OK) { Content = new StringContent(json, Encoding.UTF8, "application/json") };
        }
    }

}
