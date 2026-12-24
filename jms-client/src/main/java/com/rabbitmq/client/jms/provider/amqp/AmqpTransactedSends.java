/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.rabbitmq.client.jms.provider.amqp;

import com.rabbitmq.client.jms.provider.ProviderException;

/**
 * The sends to queues in a transaction. A commit waits for their outcomes.
 */
final class AmqpTransactedSends {

    private int pending;
    private ProviderException failure;
    private Runnable waiter;

    void started() {
        pending++;
    }

    void completed(ProviderException failure) {
        pending--;
        if (failure != null) {
            fail(failure);
        } else if (pending == 0) {
            stopWaiting();
        }
    }

    void fail(ProviderException failure) {
        if (this.failure == null) {
            this.failure = failure;
        }
        stopWaiting();
    }

    boolean isDecided() {
        return pending == 0 || failure != null;
    }

    void await(Runnable waiter) {
        this.waiter = waiter;
    }

    void stopWaiting() {
        if (waiter != null) {
            Runnable resumed = waiter;
            waiter = null;
            resumed.run();
        }
    }

    /**
     * @return the first failure of a send, or null.
     */
    ProviderException end() {
        waiter = null;
        return failure;
    }
}
