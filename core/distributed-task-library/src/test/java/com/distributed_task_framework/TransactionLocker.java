package com.distributed_task_framework;

import lombok.AccessLevel;
import lombok.experimental.FieldDefaults;
import lombok.experimental.NonFinal;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.concurrent.BrokenBarrierException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

@FieldDefaults(level = AccessLevel.PRIVATE, makeFinal = true)
public class TransactionLocker {
    CyclicBarrier beforeBarrier = new CyclicBarrier(2);
    CountDownLatch afterBarrier = new CountDownLatch(1);
    @NonFinal
    CompletableFuture<Void> voidCompletableFuture;
    PlatformTransactionManager transactionManager;
    Runnable action;

    public TransactionLocker(PlatformTransactionManager transactionManager, Runnable action) {
        this.transactionManager = transactionManager;
        this.action = action;
    }

    public void runAndLock() throws BrokenBarrierException, InterruptedException {
        voidCompletableFuture = CompletableFuture.runAsync(
            () -> new TransactionTemplate(transactionManager).executeWithoutResult(status -> {
                action.run();
                try {
                    beforeBarrier.await(10, TimeUnit.SECONDS);
                    if (!afterBarrier.await(10, TimeUnit.SECONDS)) {
                        throw new RuntimeException();
                    }
                } catch (InterruptedException | BrokenBarrierException | TimeoutException e) {
                    throw new RuntimeException(e);
                }
            })
        );
        beforeBarrier.await();
    }

    public void unlock() throws ExecutionException, InterruptedException, TimeoutException {
        afterBarrier.countDown();
        voidCompletableFuture.get(10, TimeUnit.SECONDS);
    }
}
