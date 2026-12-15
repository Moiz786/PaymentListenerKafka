package com.example.payments;

public record TransactionInsight(RiskCategory riskCategory, String failureReasonSummary, boolean flagForReview) {

    public TransactionInsight {
        if (riskCategory == null || failureReasonSummary == null || failureReasonSummary.isBlank()
                || failureReasonSummary.length() > 600) {
            throw new IllegalArgumentException("Expected a risk category and a brief summary");
        }
    }

    public enum RiskCategory { LOW, MEDIUM, HIGH, UNKNOWN }
}
