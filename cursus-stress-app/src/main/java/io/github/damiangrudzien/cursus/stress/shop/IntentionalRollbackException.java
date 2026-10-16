package io.github.damiangrudzien.cursus.stress.shop;

/**
 * Thrown after both the business write and the outbox write have happened, to prove that a
 * rolled-back business transaction never leaks its event to the broker.
 */
public class IntentionalRollbackException extends RuntimeException {

    public IntentionalRollbackException(String message) {
        super(message);
    }
}
