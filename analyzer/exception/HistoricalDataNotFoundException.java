package com.stark.analyzer.exception;

public class HistoricalDataNotFoundException extends RuntimeException {
    public HistoricalDataNotFoundException(String message) {
        super(message);
    }
}
