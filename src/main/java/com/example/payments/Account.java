package com.example.payments;

import java.math.BigDecimal;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;

@Entity
public class Account {

    @Id
    private String id;

    @Column(nullable = false, length = 3)
    private String currency;

    @Column(nullable = false, precision = 19, scale = 2)
    private BigDecimal balance;

    protected Account() {}

    Account(String id, String currency, String balance) {
        this.id = id;
        this.currency = currency;
        this.balance = new BigDecimal(balance);
    }

    public String getId() { return id; }
    public String getCurrency() { return currency; }
    public BigDecimal getBalance() { return balance; }

    void debit(BigDecimal amount) { balance = balance.subtract(amount); }
    void credit(BigDecimal amount) { balance = balance.add(amount); }
}
