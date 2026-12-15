package com.example.payments;

import jakarta.persistence.EntityManager;
import jakarta.validation.Validator;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

@Service
public class TransferService {

    private final AccountRepository accounts;
    private final LedgerRepository ledger;
    private final AuditService audit;
    private final Validator validator;
    private final EntityManager entities;

    TransferService(AccountRepository accounts, LedgerRepository ledger, AuditService audit,
                    Validator validator, EntityManager entities) {
        this.accounts = accounts;
        this.ledger = ledger;
        this.audit = audit;
        this.validator = validator;
        this.entities = entities;
    }

    @Transactional(propagation = Propagation.REQUIRED, rollbackFor = Exception.class)
    public boolean transfer(TransferEvent event) throws TransferRejectedException {
        var violations = validator.validate(event);
        if (!violations.isEmpty()) {
            var violation = violations.iterator().next();
            throw new TransferRejectedException(violation.getPropertyPath() + " " + violation.getMessage());
        }
        if (ledger.existsById(event.txId())) {
            return false;
        }

        audit.recordAttempt(event.txId());
        TransferRequest transfer = event.transfer();
        if (transfer.accountFrom().equals(transfer.accountTo())) {
            throw new TransferRejectedException("Source and destination must differ");
        }

        // Lock accounts in the same order for both directions of a transfer.
        boolean sourceFirst = transfer.accountFrom().compareTo(transfer.accountTo()) < 0;
        Account first = lock(sourceFirst ? transfer.accountFrom() : transfer.accountTo());
        Account second = lock(sourceFirst ? transfer.accountTo() : transfer.accountFrom());
        if (ledger.existsById(event.txId())) {
            return false;
        }

        Account source = sourceFirst ? first : second;
        Account destination = sourceFirst ? second : first;
        if (!source.getCurrency().equals(transfer.currency()) || !destination.getCurrency().equals(transfer.currency())) {
            throw new TransferRejectedException("Transfer currency must match both accounts");
        }
        if (source.getBalance().compareTo(transfer.amount()) < 0) {
            throw new TransferRejectedException("Insufficient funds in the source account");
        }

        source.debit(transfer.amount());
        destination.credit(transfer.amount());
        entities.persist(new LedgerEntry(event));
        if (transfer.shouldFail()) {
            // Send the updates to H2 before throwing so the demo exercises a real rollback.
            entities.flush();
            throw new TransferRejectedException("Simulated failure after flushing transfer updates");
        }
        return true;
    }

    private Account lock(String id) throws TransferRejectedException {
        return accounts.findLockedById(id)
                .orElseThrow(() -> new TransferRejectedException("Source or destination account does not exist"));
    }
}
