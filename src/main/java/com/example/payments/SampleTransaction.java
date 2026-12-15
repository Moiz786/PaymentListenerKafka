package com.example.payments;

import java.math.BigDecimal;

import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.Column;

@Entity
public class SampleTransaction {

    @Id
    private String txId;
    private String accountFrom;
    private String accountTo;
    @Column(precision = 19, scale = 2)
    private BigDecimal amount;
    private String currency;
    @Enumerated(EnumType.STRING)
    private TransferRequest.Type txType;
    private boolean shouldFail;
    private String description;

    protected SampleTransaction() {}

    SampleTransaction(String txId, TransferRequest transfer) {
        this.txId = txId;
        accountFrom = transfer.accountFrom();
        accountTo = transfer.accountTo();
        amount = transfer.amount();
        currency = transfer.currency();
        txType = transfer.txType();
        shouldFail = transfer.shouldFail();
        description = transfer.description();
    }

    TransferEvent asEvent(String eventId) {
        return new TransferEvent(eventId, new TransferRequest(
                accountFrom, accountTo, amount, currency, txType, shouldFail, description));
    }

    public String getTxId() { return txId; }
    public String getAccountFrom() { return accountFrom; }
    public String getAccountTo() { return accountTo; }
    public BigDecimal getAmount() { return amount; }
    public String getCurrency() { return currency; }
    public TransferRequest.Type getTxType() { return txType; }
    public boolean isShouldFail() { return shouldFail; }
    public String getDescription() { return description; }
}
