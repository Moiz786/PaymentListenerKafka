package com.example.payments;

public class TransferRejectedException extends Exception {
    public TransferRejectedException(String message) {
        super(message);
    }
}
