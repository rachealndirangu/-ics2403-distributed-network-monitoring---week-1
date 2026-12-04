// ===================================================================================================
// Power Query (M) for PAGE 2 of the dashboard: "Resilience and consistency" (Milestone 11 and 12 extensions).
// Same recipe as queries.pq: Home > Transform data > New Source > Blank Query > Advanced Editor, paste each block.
// Uses the same parameter  DataFolder  (text, trailing backslash).   Queries: chaos_timeline, retry_storm, erasure, causal.
// ===================================================================================================

// ---- Query 3: chaos_timeline  (state of the pipeline every 0.25 s during the chaos game day and the control run) ----
let
    Source   = Csv.Document(File.Contents(DataFolder & "results\m12_chaos_timeline.csv"), [Delimiter = ",", Encoding = 65001, QuoteStyle = QuoteStyle.Csv]),
    Promoted = Table.PromoteHeaders(Source, [PromoteAllScalars = true]),
    Typed    = Table.TransformColumnTypes(Promoted, {{"run", type text}, {"rep", Int64.Type}, {"t_s", type number}, {"archived_pct_of_log", type number},
                  {"datanodes_alive", Int64.Type}, {"under_replicated_chunks", Int64.Type}, {"leader", type text}}, "en-US")
in
    Typed

// ---- Query 4: retry_storm  (successful calls per second, per retry policy) ----------------------------
let
    Source   = Csv.Document(File.Contents(DataFolder & "results\m11_retry_storm_timeline.csv"), [Delimiter = ",", Encoding = 65001, QuoteStyle = QuoteStyle.Csv]),
    Promoted = Table.PromoteHeaders(Source, [PromoteAllScalars = true]),
    Typed    = Table.TransformColumnTypes(Promoted, {{"policy", type text}, {"rep", Int64.Type}, {"t_s", Int64.Type}, {"goodput_per_s", type number},
                  {"attempts_per_s", type number}, {"failed_calls_per_s", type number}}, "en-US")
in
    Typed

// ---- Query 5: erasure  (replication R=3 against Reed-Solomon RS(3,2)) -------------------------------------
let
    Source   = Csv.Document(File.Contents(DataFolder & "results\m12_erasure_summary.csv"), [Delimiter = ",", Encoding = 65001, QuoteStyle = QuoteStyle.Csv]),
    Promoted = Table.PromoteHeaders(Source, [PromoteAllScalars = true]),
    Typed    = Table.TransformColumnTypes(Promoted, {{"scheme", type text}, {"storage_overhead_x", type number}, {"write_mb_s", type number},
                  {"read_healthy_mb_s", type number}, {"repair_traffic_x_lost_data", type number}, {"repair_network_mb", type number},
                  {"seconds_until_healthy", type number}}, "en-US")
in
    Typed

// ---- Query 6: causal  (anomaly rate of three consistency modes, with and without a slow link) ---------------
let
    Source   = Csv.Document(File.Contents(DataFolder & "results\m11_causal.csv"), [Delimiter = ",", Encoding = 65001, QuoteStyle = QuoteStyle.Csv]),
    Promoted = Table.PromoteHeaders(Source, [PromoteAllScalars = true]),
    Typed    = Table.TransformColumnTypes(Promoted, {{"mode", type text}, {"link", type text}, {"trials", Int64.Type}, {"anomalies", Int64.Type},
                  {"anomaly_pct", type number}, {"write_ms_mean", type number}, {"read_ms_mean", type number},
                  {"reply_visible_at_node2_ms_median", type number}, {"messages_per_trial", type number}}, "en-US"),
    Short    = Table.AddColumn(Typed, "link_short", each if Text.Contains([link], "slowed") then "one slow link (40 ms)" else "all links equal", type text)
in
    Short
