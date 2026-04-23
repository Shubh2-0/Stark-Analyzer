package com.stark.analyzer.dto;

import com.google.cloud.spring.data.firestore.Document;
import com.google.cloud.firestore.annotation.DocumentId;
import lombok.Data;

import java.util.Date;

@Data
@Document(collectionName = "price_cache")
public class CompanyPriceCache {
    
    @DocumentId
    private String ticker;
    
    private String price;
    private String change;
    private Date updatedAt;
}
