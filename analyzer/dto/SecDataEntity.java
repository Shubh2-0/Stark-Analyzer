package com.stark.analyzer.dto;

import com.google.cloud.firestore.annotation.DocumentId;
import com.google.cloud.firestore.annotation.Exclude;
import com.google.cloud.spring.data.firestore.Document;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * SEC Data Vault Entity (v95.0)
 * Mission 2: Composite document ID (ticker_YYYY_Q#) for temporal correctness.
 *            lastUpdatedEpoch stored as Unix Long for reliable, parse-free TTL checks.
 *            Added longTermDebt, shortTermDebt, operatingCashFlow for Engine FCF/D/E vetoes.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
@Document(collectionName = "sec_vault")
@com.google.cloud.firestore.annotation.IgnoreExtraProperties
public class SecDataEntity {

    @DocumentId
    private String id; // Composite key: ticker_YEAR_Q# (e.g. AAPL_2024_Q2)

    private String ticker;
    private String cik;
    private double netIncome;
    private double equity;
    private double sharesOutstanding;

    // Mission 2: Enriched XBRL fields for Engine FCF and D/E vetoes
    private double longTermDebt;
    private double shortTermDebt;
    private double operatingCashFlow;

    private String targetDate;

    // Mission 2: Store as Unix epoch millis — zero parsing, zero format ambiguity
    private long lastUpdatedEpoch;

    // Patch v106.0: Fields for Firestore mapping resilience (Flexible types for legacy data)
    private Object lastUpdated;
    private Object stale;

    private static final long TTL_RECENT_MS = 30L * 24 * 60 * 60 * 1000;   // 30 days
    private static final long TTL_HISTORICAL_MONTHS = 6;

    @Exclude
    public boolean isStale() {
        if (lastUpdatedEpoch == 0 || targetDate == null) return true;
        try {
            java.time.LocalDate targetDT = java.time.LocalDate.parse(targetDate);
            long monthsSinceTarget = java.time.temporal.ChronoUnit.MONTHS.between(targetDT, java.time.LocalDate.now());

            // Historical data (>6 months old) is immutable — never expires
            if (monthsSinceTarget > TTL_HISTORICAL_MONTHS) return false;

            // Recent data expires after 30 days
            long ageMs = System.currentTimeMillis() - lastUpdatedEpoch;
            return ageMs > TTL_RECENT_MS;
        } catch (Exception e) {
            return true;
        }
    }
}
