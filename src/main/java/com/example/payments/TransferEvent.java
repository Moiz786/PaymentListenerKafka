package com.example.payments;

import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;

public record TransferEvent(
        @NotBlank @Size(max = 80) String txId,
        @NotNull @Valid TransferRequest transfer) {
}
