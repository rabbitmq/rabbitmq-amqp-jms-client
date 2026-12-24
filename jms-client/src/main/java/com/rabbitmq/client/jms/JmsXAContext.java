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
package com.rabbitmq.client.jms;

import javax.transaction.xa.XAResource;

import jakarta.jms.JMSContext;
import jakarta.jms.JMSException;
import jakarta.jms.TransactionInProgressRuntimeException;
import jakarta.jms.XAJMSContext;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A context whose work is part of the XA transactions that a transaction manager controls.
 */
public class JmsXAContext extends JmsContext implements XAJMSContext {

    private static final Logger LOG = LoggerFactory.getLogger(JmsXAContext.class);

    private volatile JmsXASession xaSession;

    public JmsXAContext(JmsXAConnection connection) {
        super(connection, JMSContext.SESSION_TRANSACTED);
    }

    @Override
    protected JmsSession createSession(JmsConnection connection, int sessionMode) throws JMSException {
        xaSession = (JmsXASession) ((JmsXAConnection) connection).createXASession();
        return xaSession;
    }

    /**
     * The broker rolls back the branches of a closed connection that are not prepared, and a
     * prepared branch could then only be completed by recovery.
     */
    @Override
    protected void closeConnection() throws JMSException {
        JmsXASession session = xaSession;
        if (session == null) {
            super.closeConnection();
            return;
        }
        ((JmsXAResource) session.getXAResource()).closeConnectionWhenBranchesComplete(() -> {
            try {
                super.closeConnection();
            } catch (JMSException e) {
                LOG.debug("Failed to close the connection of completed XA branches: {}", e.getMessage());
            }
        });
    }

    @Override
    public JMSContext getContext() {
        return this;
    }

    @Override
    public XAResource getXAResource() {
        return ((JmsXASession) getSession()).getXAResource();
    }

    @Override
    public void commit() {
        throw new TransactionInProgressRuntimeException("An XA context cannot commit, the transaction manager does");
    }

    @Override
    public void rollback() {
        throw new TransactionInProgressRuntimeException("An XA context cannot roll back, the transaction manager does");
    }
}
