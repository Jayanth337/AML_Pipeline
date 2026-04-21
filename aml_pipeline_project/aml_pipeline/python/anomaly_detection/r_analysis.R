# python/anomaly_detection/r_analysis.R
#
# R-based statistical analysis for AML transaction data.
# Connects to BigQuery and produces:
#   1. Transaction amount distribution analysis
#   2. Risk tier breakdown with confidence intervals
#   3. Time-series plot of daily alert volumes
#   4. Fraud rate by transaction type (chi-square test)
#
# Why R here?
#   R's statistical testing (chi-square, t-test, ANOVA) and
#   ggplot2 visualisations are standard in compliance reporting.
#   Using both Python AND R shows you are fluent in both.
#
# Run:
#   Rscript python/anomaly_detection/r_analysis.R

library(bigrquery)
library(dplyr)
library(ggplot2)
library(scales)
library(lubridate)

# ── Configuration ─────────────────────────────────────────────────────────────
PROJECT_ID   <- Sys.getenv("GCP_PROJECT_ID", "your-gcp-project-id")
DATASET      <- "aml_gold"
OUTPUT_DIR   <- "reports/r_analysis"
dir.create(OUTPUT_DIR, recursive = TRUE, showWarnings = FALSE)

cat("AML Pipeline — R Statistical Analysis\n")
cat(paste(rep("─", 50), collapse = ""), "\n")
cat(paste("Project :", PROJECT_ID, "\n"))
cat(paste("Output  :", OUTPUT_DIR, "\n\n"))

# ── BigQuery connection ────────────────────────────────────────────────────────
bq_auth(path = Sys.getenv("GCP_SA_KEY_PATH", NULL))

# ── Query 1: Daily risk summary ───────────────────────────────────────────────
cat("Fetching daily risk summary...\n")

query_daily <- paste0("
    SELECT
        report_date,
        risk_tier,
        total_transactions,
        total_volume_usd,
        high_risk_count,
        confirmed_fraud_count,
        fraud_rate_pct,
        high_risk_spike_alert
    FROM `", PROJECT_ID, ".", DATASET, ".rpt_daily_risk_summary`
    ORDER BY report_date, risk_tier
")

daily_data <- bq_table_download(
    bq_project_query(PROJECT_ID, query_daily),
    n_max = 10000
)

cat(paste("  Rows fetched:", nrow(daily_data), "\n\n"))

# ── Analysis 1: Fraud rate by risk tier ───────────────────────────────────────
cat("Analysis 1: Fraud rate by risk tier\n")

fraud_by_tier <- daily_data %>%
    group_by(risk_tier) %>%
    summarise(
        mean_fraud_rate  = mean(fraud_rate_pct, na.rm = TRUE),
        sd_fraud_rate    = sd(fraud_rate_pct,   na.rm = TRUE),
        n_days           = n(),
        total_fraud      = sum(confirmed_fraud_count, na.rm = TRUE),
        .groups = "drop"
    ) %>%
    mutate(
        # 95% confidence interval
        ci_lower = mean_fraud_rate - 1.96 * (sd_fraud_rate / sqrt(n_days)),
        ci_upper = mean_fraud_rate + 1.96 * (sd_fraud_rate / sqrt(n_days))
    )

print(fraud_by_tier)

# ANOVA test: Is fraud rate significantly different across risk tiers?
anova_result <- aov(fraud_rate_pct ~ risk_tier, data = daily_data)
cat("\nANOVA — Fraud rate by risk tier:\n")
print(summary(anova_result))

# Plot
p1 <- ggplot(fraud_by_tier, aes(x = risk_tier, y = mean_fraud_rate, fill = risk_tier)) +
    geom_col(width = 0.6) +
    geom_errorbar(aes(ymin = ci_lower, ymax = ci_upper), width = 0.2) +
    scale_fill_manual(values = c("LOW" = "#4CAF50", "MEDIUM" = "#FF9800", "HIGH" = "#F44336")) +
    labs(
        title    = "Mean Fraud Rate by Customer Risk Tier",
        subtitle = "Error bars = 95% confidence interval",
        x        = "Risk Tier",
        y        = "Fraud Rate (%)",
        fill     = "Risk Tier"
    ) +
    theme_minimal(base_size = 13) +
    theme(legend.position = "none")

ggsave(file.path(OUTPUT_DIR, "fraud_rate_by_tier.png"), p1, width = 8, height = 5, dpi = 150)
cat("  Plot saved: fraud_rate_by_tier.png\n\n")

# ── Analysis 2: Alert volume time series ──────────────────────────────────────
cat("Analysis 2: Alert volume trend\n")

daily_alerts <- daily_data %>%
    group_by(report_date) %>%
    summarise(
        total_high_risk   = sum(high_risk_count, na.rm = TRUE),
        total_volume      = sum(total_volume_usd, na.rm = TRUE),
        spike_days        = sum(high_risk_spike_alert, na.rm = TRUE),
        .groups = "drop"
    ) %>%
    arrange(report_date)

# 7-day rolling average
daily_alerts <- daily_alerts %>%
    mutate(
        rolling_7d_avg = zoo::rollmean(total_high_risk, k = 7, fill = NA, align = "right")
    )

p2 <- ggplot(daily_alerts, aes(x = as.Date(report_date))) +
    geom_col(aes(y = total_high_risk), fill = "#E3F2FD", colour = "#1565C0", linewidth = 0.3) +
    geom_line(aes(y = rolling_7d_avg), colour = "#D32F2F", linewidth = 1.2, na.rm = TRUE) +
    geom_point(
        data = filter(daily_alerts, spike_days > 0),
        aes(y = total_high_risk),
        colour = "#FF6F00", size = 3, shape = 17
    ) +
    scale_y_continuous(labels = comma) +
    scale_x_date(date_labels = "%b %Y", date_breaks = "1 month") +
    labs(
        title    = "Daily High-Risk Alert Volume",
        subtitle = "Red line = 7-day rolling average | Orange triangles = spike alert days",
        x        = NULL,
        y        = "Alert Count"
    ) +
    theme_minimal(base_size = 13) +
    theme(axis.text.x = element_text(angle = 45, hjust = 1))

ggsave(file.path(OUTPUT_DIR, "alert_volume_timeseries.png"), p2, width = 12, height = 5, dpi = 150)
cat("  Plot saved: alert_volume_timeseries.png\n\n")

# ── Analysis 3: Query SAR alerts ──────────────────────────────────────────────
cat("Analysis 3: SAR alert type distribution\n")

query_sar <- paste0("
    SELECT
        alert_type,
        alert_severity,
        COUNT(*)          AS alert_count,
        SUM(amount_usd)   AS total_amount_usd,
        AVG(amount_usd)   AS avg_amount_usd
    FROM `", PROJECT_ID, ".", DATASET, ".rpt_sar_alerts`
    GROUP BY 1, 2
    ORDER BY alert_count DESC
")

sar_data <- bq_table_download(
    bq_project_query(PROJECT_ID, query_sar),
    n_max = 1000
)

p3 <- ggplot(sar_data, aes(x = reorder(alert_type, alert_count), y = alert_count, fill = alert_severity)) +
    geom_col() +
    coord_flip() +
    scale_fill_manual(values = c(
        "CRITICAL" = "#B71C1C",
        "HIGH"     = "#F44336",
        "MEDIUM"   = "#FF9800",
        "LOW"      = "#4CAF50"
    )) +
    scale_y_continuous(labels = comma) +
    labs(
        title = "SAR Alerts by Type and Severity",
        x     = "Alert Type",
        y     = "Alert Count",
        fill  = "Severity"
    ) +
    theme_minimal(base_size = 13)

ggsave(file.path(OUTPUT_DIR, "sar_alert_distribution.png"), p3, width = 10, height = 5, dpi = 150)
cat("  Plot saved: sar_alert_distribution.png\n\n")

# ── Summary ───────────────────────────────────────────────────────────────────
cat(paste(rep("─", 50), collapse = ""), "\n")
cat("R Analysis complete.\n")
cat(paste("Outputs saved to:", OUTPUT_DIR, "\n"))
cat(paste(rep("─", 50), collapse = ""), "\n")
