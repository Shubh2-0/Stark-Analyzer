package com.stark.analyzer.dto;

import com.google.cloud.firestore.annotation.DocumentId;
import com.google.cloud.spring.data.firestore.Document;
import lombok.Data;

import java.util.Date;

/**
 * STARK Company Overview Cache (v101.0)
 * Serves as the 'Immortal Sector' store — sector and description are persisted to Firestore
 * and never re-fetched from FMP if the entry already exists.
 */
@Data
@Document(collectionName = "overview_cache")
public class CompanyOverviewCache {

    @DocumentId
    private String ticker;

    private String overviewData;
    private String sma50;
    private String sma200;

    /** Immortal Sector (v101.0): Persisted from FMP profile on first successful fetch. */
    private String sector;

    /** Short company description — cached alongside sector to eliminate repeated API calls. */
    private String description;

    /** Epoch millis of last successful FMP fetch. Used for TTL decisions. */
    private long lastFetchedAt;

    private Date updatedAt;
}
