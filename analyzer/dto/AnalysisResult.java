package com.stark.analyzer.dto;

import com.google.cloud.spring.data.firestore.Document;
import com.google.cloud.firestore.annotation.DocumentId;
import lombok.Data;
import java.util.Date;
import java.util.List;

// Esto le dice a Firestore que guarde los objetos en la colección "analisis_financiero"
@Document(collectionName = "analisis_financiero")
@Data
public class AnalysisResult {
    
    @DocumentId
    private String id; // Firestore generará un ID aleatorio único para cada análisis
    
    private String ticker;
    private double sentiment_score;
    private String executive_summary;
    private String technical_timing;
    private List<String> top_risks;
    private Date createdAt; // La estampa de tiempo
}
