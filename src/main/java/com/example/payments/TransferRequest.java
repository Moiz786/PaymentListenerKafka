package com.example.payments;

import java.math.BigDecimal;

import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.Digits;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;

public record TransferRequest(
        @NotBlank @Size(max = 32) String accountFrom,
        @NotBlank @Size(max = 32) String accountTo,
        @NotNull @DecimalMin("0.01") @Digits(integer = 12, fraction = 2) BigDecimal amount,
        @NotNull @Pattern(regexp = "[A-Z]{3}") String currency,
        @NotNull Type txType,
        boolean shouldFail,
        @NotBlank @Size(max = 240) String description) {

    public enum Type { TRANSFER, INVOICE, REFUND }
}
