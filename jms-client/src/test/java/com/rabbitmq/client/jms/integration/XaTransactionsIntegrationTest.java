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
package com.rabbitmq.client.jms.integration;

import static org.hamcrest.Matchers.arrayContaining;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.nullValue;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.URI;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import javax.transaction.xa.XAException;
import javax.transaction.xa.XAResource;
import javax.transaction.xa.Xid;

import jakarta.jms.MessageConsumer;
import jakarta.jms.MessageProducer;
import jakarta.jms.JMSContext;
import jakarta.jms.JMSException;
import jakarta.jms.TransactionInProgressException;
import jakarta.jms.TransactionInProgressRuntimeException;
import jakarta.jms.XAJMSContext;
import jakarta.jms.XASession;

import com.rabbitmq.client.jms.JmsConnection;
import com.rabbitmq.client.jms.JmsConnectionFactory;
import com.rabbitmq.client.jms.JmsDefaultConnectionListener;
import com.rabbitmq.client.jms.JmsXAConnection;
import com.rabbitmq.client.jms.message.JmsInboundMessageDispatch;
import com.rabbitmq.client.jms.test.QpidJmsTestCase;
import com.rabbitmq.client.jms.test.testpeer.ListDescribedType;
import com.rabbitmq.client.jms.test.testpeer.TestAmqpPeer;
import com.rabbitmq.client.jms.test.testpeer.basictypes.ReceiverSettleMode;
import com.rabbitmq.client.jms.test.testpeer.basictypes.Role;
import com.rabbitmq.client.jms.test.testpeer.basictypes.SenderSettleMode;
import com.rabbitmq.client.jms.test.testpeer.describedtypes.Accepted;
import com.rabbitmq.client.jms.test.testpeer.describedtypes.AttachFrame;
import com.rabbitmq.client.jms.test.testpeer.describedtypes.Declared;
import com.rabbitmq.client.jms.test.testpeer.describedtypes.Modified;
import com.rabbitmq.client.jms.test.testpeer.describedtypes.Released;
import com.rabbitmq.client.jms.test.testpeer.describedtypes.Rejected;
import com.rabbitmq.client.jms.test.testpeer.describedtypes.TransactionalState;
import com.rabbitmq.client.jms.test.testpeer.describedtypes.sections.AmqpValueDescribedType;
import com.rabbitmq.client.jms.test.testpeer.matchers.AcceptedMatcher;
import com.rabbitmq.client.jms.test.testpeer.matchers.AttachMatcher;
import com.rabbitmq.client.jms.test.testpeer.matchers.CoordinatorMatcher;
import com.rabbitmq.client.jms.test.testpeer.matchers.ModifiedMatcher;
import com.rabbitmq.client.jms.test.testpeer.matchers.ReleasedMatcher;
import com.rabbitmq.client.jms.test.testpeer.matchers.TransactionalStateMatcher;
import com.rabbitmq.client.jms.test.testpeer.matchers.sections.MessageAnnotationsSectionMatcher;
import com.rabbitmq.client.jms.test.testpeer.matchers.sections.MessageHeaderSectionMatcher;
import com.rabbitmq.client.jms.test.testpeer.matchers.sections.MessagePropertiesSectionMatcher;
import com.rabbitmq.client.jms.test.testpeer.matchers.sections.TransferPayloadCompositeMatcher;
import com.rabbitmq.client.jms.test.testpeer.matchers.types.EncodedAmqpValueMatcher;
import org.apache.qpid.proton.amqp.Binary;
import org.apache.qpid.proton.amqp.DescribedType;
import org.apache.qpid.proton.amqp.Symbol;
import org.apache.qpid.proton.amqp.UnsignedInteger;
import org.apache.qpid.proton.amqp.UnsignedLong;
import org.apache.qpid.proton.amqp.transaction.TxnCapability;
import org.apache.qpid.proton.codec.Data;
import org.hamcrest.Description;
import org.hamcrest.TypeSafeMatcher;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Tests for the XA transactions of the RabbitMQ AMQP 1.0 extension.
 */
public class XaTransactionsIntegrationTest extends QpidJmsTestCase {

    private static final Symbol XA_CAPABILITY = Symbol.valueOf("rabbitmq:xa");
    private static final UnsignedLong DECLARE = UnsignedLong.valueOf(0x31L);
    private static final Symbol XID = Symbol.valueOf("rabbitmq:xid");
    private static final Symbol XA_PREPARE = Symbol.valueOf("rabbitmq:xa-prepare");
    private static final Symbol XA_COMMIT = Symbol.valueOf("rabbitmq:xa-commit");
    private static final Symbol XA_ROLLBACK = Symbol.valueOf("rabbitmq:xa-rollback");
    private static final Symbol XA_RECOVER = Symbol.valueOf("rabbitmq:xa-recover");
    private static final Symbol XIDS = Symbol.valueOf("x-opt-rabbitmq-xids");
    private static final Symbol MORE = Symbol.valueOf("x-opt-rabbitmq-more");

    private static final Binary TXN_ID_1 = new Binary(new byte[] { 1, 2, 3, 4 });
    private static final Binary TXN_ID_2 = new Binary(new byte[] { 5, 6, 7, 8 });

    private final IntegrationTestFixture testFixture = new IntegrationTestFixture();

    @ParameterizedTest
    @ValueSource(ints = {60, 1800})
    @Timeout(20)
    public void testTransactionTimeoutBeforeStart(int seconds) throws Exception {
        try (TestAmqpPeer peer = new TestAmqpPeer()) {
            JmsXAConnection connection = createXAConnection(peer);
            peer.expectBegin();
            XASession session = connection.createXASession();
            XAResource resource = session.getXAResource();
            expectXaCoordinatorAttach(peer, UnsignedInteger.valueOf(seconds));

            assertEquals(seconds, resource.getTransactionTimeout());
            assertFalse(resource.setTransactionTimeout(10));
            assertEquals(seconds, resource.getTransactionTimeout());

            Xid xid = new TestXid(1);
            expectXaDeclare(peer, xid, TXN_ID_1);
            resource.start(xid, XAResource.TMNOFLAGS);
            assertEquals(seconds, resource.getTransactionTimeout());
            resource.end(xid, XAResource.TMSUCCESS);
            peer.expectDischarge(TXN_ID_1, true);
            resource.rollback(xid);

            peer.expectEnd();
            session.close();
            expectXaCoordinatorAttach(peer, UnsignedInteger.valueOf(seconds));
            assertEquals(seconds, resource.getTransactionTimeout());

            peer.expectClose();
            connection.close();
            assertXaError(XAException.XAER_RMFAIL, resource::getTransactionTimeout);
            peer.waitForAllHandlersToComplete(1000);
        }
    }

    @Test
    @Timeout(20)
    public void testTransactionTimeoutAfterFailover() throws Exception {
        try (TestAmqpPeer originalPeer = new TestAmqpPeer();
             TestAmqpPeer finalPeer = new TestAmqpPeer()) {
            originalPeer.expectSaslAnonymous();
            originalPeer.expectOpen();
            originalPeer.expectBegin();
            originalPeer.expectBegin();
            expectXaCoordinatorAttach(originalPeer, UnsignedInteger.valueOf(1800));
            originalPeer.expectSenderAttach();
            originalPeer.dropAfterLastHandler();

            finalPeer.expectSaslAnonymous();
            finalPeer.expectOpen();
            finalPeer.expectBegin();
            finalPeer.expectBegin();
            finalPeer.expectSenderAttach();
            expectXaCoordinatorAttach(finalPeer, UnsignedInteger.valueOf(60));

            JmsXAConnection connection = createFailoverXAConnection(null, originalPeer, finalPeer);
            XASession session = connection.createXASession();
            XAResource resource = session.getXAResource();
            assertEquals(1800, resource.getTransactionTimeout());

            CountDownLatch restored = awaitRestored(connection);
            session.createProducer(session.createQueue("myQueue"));
            assertTrue(restored.await(5, TimeUnit.SECONDS));
            assertEquals(60, resource.getTransactionTimeout());

            finalPeer.expectClose();
            connection.close();
            originalPeer.waitForAllHandlersToComplete(2000);
            finalPeer.waitForAllHandlersToComplete(1000);
        }
    }

    @Test
    @Timeout(20)
    public void testMissingOrInvalidTransactionTimeout() throws Exception {
        Object[] values = {null, "60", UnsignedInteger.ZERO, UnsignedInteger.valueOf(2147483648L)};
        for (Object value : values) {
            try (TestAmqpPeer peer = new TestAmqpPeer()) {
                JmsXAConnection connection = createXAConnection(peer);
                peer.expectBegin();
                XAResource resource = connection.createXASession().getXAResource();
                expectXaCoordinatorAttach(peer, value);
                assertXaError(XAException.XAER_RMERR, resource::getTransactionTimeout);

                Xid xid = new TestXid(1);
                expectXaDeclare(peer, xid, TXN_ID_1);
                resource.start(xid, XAResource.TMNOFLAGS);
                resource.end(xid, XAResource.TMSUCCESS);
                peer.expectDischarge(TXN_ID_1, true);
                resource.rollback(xid);

                peer.expectClose();
                connection.close();
                peer.waitForAllHandlersToComplete(1000);
            }
        }
    }

    @Test
    @Timeout(20)
    public void testSendsInBranchLostOnFailoverAreDropped() throws Exception {
        try (TestAmqpPeer originalPeer = new TestAmqpPeer();
             TestAmqpPeer finalPeer = new TestAmqpPeer()) {

            Xid xid = new TestXid(1);

            originalPeer.expectSaslAnonymous();
            originalPeer.expectOpen();
            originalPeer.expectBegin();
            originalPeer.expectBegin();
            expectXaCoordinatorAttach(originalPeer);
            expectXaDeclare(originalPeer, xid, TXN_ID_1);
            originalPeer.expectSenderAttach();
            TransactionalStateMatcher inBranch = new TransactionalStateMatcher().withTxnId(equalTo(TXN_ID_1));
            originalPeer.expectTransfer(textMessage("lost"), inBranch, false, false, null, false);
            originalPeer.dropAfterLastHandler();

            finalPeer.expectSaslAnonymous();
            finalPeer.expectOpen();
            finalPeer.expectBegin();
            finalPeer.expectBegin();
            finalPeer.expectSenderAttach();

            JmsXAConnection connection = createFailoverXAConnection("jms.forceSyncSend=true", originalPeer, finalPeer);
            XASession session = connection.createXASession();
            XAResource resource = session.getXAResource();

            resource.start(xid, XAResource.TMNOFLAGS);
            MessageProducer producer = session.createProducer(session.createQueue("myQueue"));

            // Returns once the send has been replayed on the final peer.
            producer.send(session.createTextMessage("lost"));
            producer.send(session.createTextMessage("dropped"));

            resource.end(xid, XAResource.TMSUCCESS);
            assertXaError(XAException.XA_RBROLLBACK, () -> resource.prepare(xid));

            finalPeer.expectTransfer(textMessage("outside"));
            producer.send(session.createTextMessage("outside"));

            finalPeer.expectClose();
            connection.close();

            originalPeer.waitForAllHandlersToComplete(2000);
            finalPeer.waitForAllHandlersToComplete(1000);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"prepare", "commit", "rollback"})
    @Timeout(20)
    public void testBranchOfClosedSessionLostOnFailover(String completion) throws Exception {
        try (TestAmqpPeer originalPeer = new TestAmqpPeer();
             TestAmqpPeer finalPeer = new TestAmqpPeer()) {

            Xid xid = new TestXid(1);

            originalPeer.expectSaslAnonymous();
            originalPeer.expectOpen();
            originalPeer.expectBegin();
            originalPeer.expectBegin();
            expectXaCoordinatorAttach(originalPeer);
            expectXaDeclare(originalPeer, xid, TXN_ID_1);
            originalPeer.expectBegin();
            originalPeer.dropAfterLastHandler();

            finalPeer.expectSaslAnonymous();
            finalPeer.expectOpen();
            finalPeer.expectBegin();
            finalPeer.expectBegin();

            JmsXAConnection connection = createFailoverXAConnection(null, originalPeer, finalPeer);
            CountDownLatch restored = awaitRestored(connection);
            XASession session = connection.createXASession();
            XAResource resource = session.getXAResource();

            resource.start(xid, XAResource.TMNOFLAGS);
            session.close();
            connection.createXASession();
            assertTrue(restored.await(5, TimeUnit.SECONDS));

            resource.end(xid, XAResource.TMSUCCESS);
            switch (completion) {
                case "prepare":
                    assertXaError(XAException.XA_RBROLLBACK, () -> resource.prepare(xid));
                    break;
                case "commit":
                    assertXaError(XAException.XA_RBROLLBACK, () -> resource.commit(xid, true));
                    break;
                case "rollback":
                    resource.rollback(xid);
                    break;
            }

            finalPeer.expectClose();
            connection.close();

            originalPeer.waitForAllHandlersToComplete(2000);
            finalPeer.waitForAllHandlersToComplete(1000);
        }
    }

    @Test
    @Timeout(20)
    public void testAcknowledgementsInBranchLostOnFailoverAreGivenBack() throws Exception {
        try (TestAmqpPeer originalPeer = new TestAmqpPeer();
             TestAmqpPeer finalPeer = new TestAmqpPeer()) {

            Xid xid = new TestXid(1);

            originalPeer.expectSaslAnonymous();
            originalPeer.expectOpen();
            originalPeer.expectBegin();
            originalPeer.expectBegin();
            expectXaCoordinatorAttach(originalPeer);
            expectXaDeclare(originalPeer, xid, TXN_ID_1);
            originalPeer.dropAfterLastHandler();

            finalPeer.expectSaslAnonymous();
            finalPeer.expectOpen();
            finalPeer.expectBegin();
            finalPeer.expectBegin();

            JmsXAConnection connection = createFailoverXAConnection(null, originalPeer, finalPeer);
            CountDownLatch restored = awaitRestored(connection);
            connection.start();
            XASession session = connection.createXASession();
            XAResource resource = session.getXAResource();

            resource.start(xid, XAResource.TMNOFLAGS);
            assertTrue(restored.await(5, TimeUnit.SECONDS), "Should reconnect to the final peer");

            finalPeer.expectReceiverAttach();
            finalPeer.expectLinkFlowRespondWithTransfer(null, null, null, null, new AmqpValueDescribedType("content"), 1);
            MessageConsumer consumer = session.createConsumer(session.createQueue("myQueue"));
            assertNotNull(consumer.receive(3000));

            finalPeer.expectDisposition(true, new ModifiedMatcher().withDeliveryFailed(equalTo(true)));
            resource.rollback(xid);

            finalPeer.expectSenderAttach();
            finalPeer.expectTransfer(textMessage("outside"));
            MessageProducer producer = session.createProducer(session.createQueue("myQueue"));
            producer.send(session.createTextMessage("outside"));

            finalPeer.expectClose();
            connection.close();

            originalPeer.waitForAllHandlersToComplete(2000);
            finalPeer.waitForAllHandlersToComplete(1000);
        }
    }

    @Test
    @Timeout(20)
    public void testOnlyPreparedBranchesSurviveFailover() throws Exception {
        try (TestAmqpPeer originalPeer = new TestAmqpPeer();
             TestAmqpPeer finalPeer = new TestAmqpPeer()) {

            Xid prepared = new TestXid(1);
            Xid lost = new TestXid(2);

            originalPeer.expectSaslAnonymous();
            originalPeer.expectOpen();
            originalPeer.expectBegin();
            originalPeer.expectBegin();
            expectXaCoordinatorAttach(originalPeer);
            expectXaDeclare(originalPeer, prepared, TXN_ID_1);
            expectXaControl(originalPeer, XA_PREPARE, TXN_ID_1, new Accepted());
            expectXaDeclare(originalPeer, lost, TXN_ID_2);
            originalPeer.dropAfterLastHandler();

            finalPeer.expectSaslAnonymous();
            finalPeer.expectOpen();
            finalPeer.expectBegin();
            finalPeer.expectBegin();

            JmsXAConnection connection = createFailoverXAConnection(null, originalPeer, finalPeer);
            CountDownLatch restored = awaitRestored(connection);
            XASession session = connection.createXASession();
            XAResource resource = session.getXAResource();

            resource.start(prepared, XAResource.TMNOFLAGS);
            resource.end(prepared, XAResource.TMSUCCESS);
            assertEquals(XAResource.XA_OK, resource.prepare(prepared));
            resource.start(lost, XAResource.TMNOFLAGS);
            assertTrue(restored.await(5, TimeUnit.SECONDS), "Should reconnect to the final peer");

            resource.end(lost, XAResource.TMSUCCESS);
            Xid next = new TestXid(3);
            expectXaCoordinatorAttach(finalPeer);
            expectXaDeclare(finalPeer, next, TXN_ID_2);
            resource.start(next, XAResource.TMNOFLAGS);
            resource.rollback(lost);
            assertXaError(XAException.XAER_NOTA, () -> resource.prepare(lost));

            expectXaControl(finalPeer, XA_COMMIT, xid(prepared), new Accepted());
            resource.commit(prepared, false);
            resource.end(next, XAResource.TMSUCCESS);
            finalPeer.expectDischarge(TXN_ID_2, true);
            resource.rollback(next);

            finalPeer.expectClose();
            connection.close();

            originalPeer.waitForAllHandlersToComplete(2000);
            finalPeer.waitForAllHandlersToComplete(1000);
        }
    }

    @Test
    @Timeout(20)
    public void testSessionRollbackAndCommitFailWithoutSideEffects() throws Exception {
        try (TestAmqpPeer testPeer = new TestAmqpPeer()) {
            Xid xid = new TestXid(1);

            JmsXAConnection connection = createXAConnection(testPeer);
            CountDownLatch prefetched = new CountDownLatch(1);
            connection.addConnectionListener(new JmsDefaultConnectionListener() {
                @Override
                public void onInboundMessage(JmsInboundMessageDispatch envelope) {
                    prefetched.countDown();
                }
            });
            connection.start();

            testPeer.expectBegin();
            XASession session = connection.createXASession();
            XAResource resource = session.getXAResource();

            testPeer.expectReceiverAttach();
            testPeer.expectLinkFlowRespondWithTransfer(null, null, null, null, new AmqpValueDescribedType("content"), 1);
            MessageConsumer consumer = session.createConsumer(session.createQueue("myQueue"));
            assertTrue(prefetched.await(5, TimeUnit.SECONDS), "Should have prefetched the message");

            expectXaCoordinatorAttach(testPeer);
            expectXaDeclare(testPeer, xid, TXN_ID_1);
            resource.start(xid, XAResource.TMNOFLAGS);

            assertThrows(TransactionInProgressException.class, session::rollback);
            assertThrows(TransactionInProgressException.class, session::commit);

            TransactionalStateMatcher accepted = new TransactionalStateMatcher()
                .withTxnId(equalTo(TXN_ID_1)).withOutcome(new AcceptedMatcher());
            testPeer.expectDisposition(false, accepted);
            assertNotNull(consumer.receiveNoWait());

            testPeer.expectClose();
            connection.close();

            testPeer.waitForAllHandlersToComplete(1000);
        }
    }

    @Test
    @Timeout(20)
    public void testXaContextCommitsInTwoPhases() throws Exception {
        try (TestAmqpPeer testPeer = new TestAmqpPeer()) {
            Xid xid = new TestXid(1);

            testPeer.expectSaslPlain("guest", "guest");
            testPeer.expectOpen();
            testPeer.expectBegin();
            String uri = testFixture.buildURI(testPeer, false, null);
            XAJMSContext context = new JmsConnectionFactory(uri).createXAContext("guest", "guest");
            assertTrue(context.getTransacted());
            assertEquals(JMSContext.SESSION_TRANSACTED, context.getSessionMode());
            assertTrue(context.getContext() == context);

            testPeer.expectBegin();
            XAResource resource = context.getXAResource();
            expectXaCoordinatorAttach(testPeer);
            expectXaDeclare(testPeer, xid, TXN_ID_1);
            resource.start(xid, XAResource.TMNOFLAGS);

            testPeer.expectSenderAttach();
            TransactionalStateMatcher inBranch = new TransactionalStateMatcher().withTxnId(equalTo(TXN_ID_1));
            testPeer.expectTransfer(textMessage("m1"), inBranch,
                                    new TransactionalState().setTxnId(TXN_ID_1).setOutcome(new Accepted()), true);
            context.createProducer().send(context.createQueue("myQueue"), "m1");

            assertThrows(TransactionInProgressRuntimeException.class, context::commit);
            assertThrows(TransactionInProgressRuntimeException.class, context::rollback);

            resource.end(xid, XAResource.TMSUCCESS);
            expectXaControl(testPeer, XA_PREPARE, TXN_ID_1, new Accepted());
            assertEquals(XAResource.XA_OK, resource.prepare(xid));
            expectXaControl(testPeer, XA_COMMIT, xid(xid), new Accepted());
            resource.commit(xid, false);

            testPeer.expectEnd();
            testPeer.expectClose();
            context.close();

            testPeer.waitForAllHandlersToComplete(1000);
        }
    }

    @Test
    @Timeout(20)
    public void testXaContextClosedBeforePrepareKeepsConnectionUntilCommit() throws Exception {
        try (TestAmqpPeer testPeer = new TestAmqpPeer()) {
            Xid xid = new TestXid(1);

            testPeer.expectSaslPlain("guest", "guest");
            testPeer.expectOpen();
            testPeer.expectBegin();
            String uri = testFixture.buildURI(testPeer, false, null);
            XAJMSContext context = new JmsConnectionFactory(uri).createXAContext("guest", "guest");

            testPeer.expectBegin();
            XAResource resource = context.getXAResource();
            expectXaCoordinatorAttach(testPeer);
            expectXaDeclare(testPeer, xid, TXN_ID_1);
            resource.start(xid, XAResource.TMNOFLAGS);

            testPeer.expectSenderAttach();
            TransactionalStateMatcher inBranch = new TransactionalStateMatcher().withTxnId(equalTo(TXN_ID_1));
            testPeer.expectTransfer(textMessage("m1"), inBranch,
                                    new TransactionalState().setTxnId(TXN_ID_1).setOutcome(new Accepted()), true);
            context.createProducer().send(context.createQueue("myQueue"), "m1");

            resource.end(xid, XAResource.TMSUCCESS);
            context.close();
            testPeer.waitForAllHandlersToComplete(1000);

            expectXaControl(testPeer, XA_PREPARE, TXN_ID_1, new Accepted());
            testPeer.expectEnd();
            assertEquals(XAResource.XA_OK, resource.prepare(xid));
            testPeer.waitForAllHandlersToComplete(1000);

            expectXaCoordinatorAttach(testPeer);
            expectXaControl(testPeer, XA_COMMIT, xid(xid), new Accepted());
            testPeer.expectClose();
            resource.commit(xid, false);

            testPeer.waitForAllHandlersToComplete(1000);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"prepare", "commit", "rollback"})
    @Timeout(20)
    public void testBranchesCanBeCompletedAfterSessionClose(String completion) throws Exception {
        try (TestAmqpPeer testPeer = new TestAmqpPeer()) {
            Xid prepared = new TestXid(1);
            Xid ended = new TestXid(2);

            JmsXAConnection connection = createXAConnection(testPeer);

            testPeer.expectBegin();
            XASession session = connection.createXASession();
            XAResource resource = session.getXAResource();

            expectXaCoordinatorAttach(testPeer);
            expectXaDeclare(testPeer, prepared, TXN_ID_1);
            expectXaControl(testPeer, XA_PREPARE, TXN_ID_1, new Accepted());
            resource.start(prepared, XAResource.TMNOFLAGS);
            resource.end(prepared, XAResource.TMSUCCESS);
            assertEquals(XAResource.XA_OK, resource.prepare(prepared));

            expectXaDeclare(testPeer, ended, TXN_ID_2);
            resource.start(ended, XAResource.TMNOFLAGS);
            resource.end(ended, XAResource.TMSUCCESS);
            session.close();

            switch (completion) {
                case "prepare":
                    expectXaControl(testPeer, XA_PREPARE, TXN_ID_2, new Accepted());
                    testPeer.expectEnd();
                    assertEquals(XAResource.XA_OK, resource.prepare(ended));
                    break;
                case "commit":
                    testPeer.expectDischarge(TXN_ID_2, false);
                    testPeer.expectEnd();
                    resource.commit(ended, true);
                    break;
                case "rollback":
                    testPeer.expectDischarge(TXN_ID_2, true);
                    testPeer.expectEnd();
                    resource.rollback(ended);
                    break;
            }
            testPeer.waitForAllHandlersToComplete(1000);

            expectXaCoordinatorAttach(testPeer);
            expectXaControl(testPeer, XA_COMMIT, xid(prepared), new Accepted());
            resource.commit(prepared, false);
            if (completion.equals("prepare")) {
                expectXaControl(testPeer, XA_COMMIT, xid(ended), new Accepted());
                resource.commit(ended, false);
            }

            testPeer.expectClose();
            connection.close();
            assertXaError(XAException.XAER_RMFAIL, () -> resource.recover(XAResource.TMSTARTRSCAN));
            testPeer.waitForAllHandlersToComplete(1000);
        }
    }

    @Test
    @Timeout(20)
    public void testSessionCloseInBranchReleasesPrefetchedMessages() throws Exception {
        try (TestAmqpPeer testPeer = new TestAmqpPeer()) {
            Xid xid = new TestXid(1);

            JmsXAConnection connection = createXAConnection(testPeer, "jms.prefetchPolicy.all=10");
            connection.start();

            testPeer.expectBegin();
            XASession session = connection.createXASession();
            XAResource resource = session.getXAResource();

            expectXaCoordinatorAttach(testPeer);
            expectXaDeclare(testPeer, xid, TXN_ID_1);
            resource.start(xid, XAResource.TMNOFLAGS);

            testPeer.expectReceiverAttach();
            testPeer.expectLinkFlowRespondWithTransfer(null, null, null, null, new AmqpValueDescribedType("content"), 2);
            TransactionalStateMatcher acceptedInBranch = new TransactionalStateMatcher()
                .withTxnId(equalTo(TXN_ID_1)).withOutcome(new AcceptedMatcher());
            testPeer.expectDisposition(false, acceptedInBranch);
            MessageConsumer consumer = session.createConsumer(session.createQueue("myQueue"));
            assertNotNull(consumer.receive(3000));
            testPeer.waitForAllHandlersToComplete(1000);

            testPeer.expectLinkFlow(true, true, greaterThan(UnsignedInteger.ZERO));
            testPeer.expectDisposition(true, new ReleasedMatcher());
            session.close();
            testPeer.waitForAllHandlersToComplete(1000);

            resource.end(xid, XAResource.TMSUCCESS);
            expectXaControl(testPeer, XA_PREPARE, TXN_ID_1, new Accepted());
            testPeer.expectDisposition(true, acceptedInBranch);
            testPeer.expectDetach(true, true, true);
            testPeer.expectEnd();
            assertEquals(XAResource.XA_OK, resource.prepare(xid));
            testPeer.waitForAllHandlersToComplete(1000);

            expectXaCoordinatorAttach(testPeer);
            expectXaControl(testPeer, XA_COMMIT, xid(xid), new Accepted());
            resource.commit(xid, false);

            testPeer.expectClose();
            connection.close();

            testPeer.waitForAllHandlersToComplete(1000);
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {XAResource.TMSUCCESS, XAResource.TMSUSPEND, XAResource.TMFAIL})
    @Timeout(20)
    public void testNewBranchRequiresPreviousBranchToPrepareOrComplete(int endFlag) throws Exception {
        try (TestAmqpPeer testPeer = new TestAmqpPeer()) {
            JmsXAConnection connection = createXAConnection(testPeer);
            testPeer.expectBegin();
            XASession session = connection.createXASession();
            XAResource resource = session.getXAResource();
            Xid first = new TestXid(1);
            Xid second = new TestXid(2);

            expectXaCoordinatorAttach(testPeer);
            expectXaDeclare(testPeer, first, TXN_ID_1);
            resource.start(first, XAResource.TMNOFLAGS);
            resource.end(first, endFlag);
            assertXaError(XAException.XAER_DUPID, () -> resource.start(first, XAResource.TMNOFLAGS));
            assertXaError(XAException.XAER_PROTO, () -> resource.start(second, XAResource.TMNOFLAGS));

            testPeer.expectDischarge(TXN_ID_1, true);
            resource.rollback(first);
            expectXaDeclare(testPeer, second, TXN_ID_2);
            resource.start(second, XAResource.TMNOFLAGS);
            resource.end(second, XAResource.TMSUCCESS);
            expectXaControl(testPeer, XA_PREPARE, TXN_ID_2, new Accepted());
            assertEquals(XAResource.XA_OK, resource.prepare(second));

            expectXaDeclare(testPeer, first, TXN_ID_1);
            resource.start(first, XAResource.TMNOFLAGS);
            testPeer.expectClose();
            connection.close();
            testPeer.waitForAllHandlersToComplete(1000);
        }
    }

    @Test
    @Timeout(20)
    public void testPersistentSendOutsideBranchReportsRejectionSynchronously() throws Exception {
        try (TestAmqpPeer testPeer = new TestAmqpPeer()) {
            JmsXAConnection connection = createXAConnection(testPeer);
            testPeer.expectBegin();
            XASession session = connection.createXASession();
            testPeer.expectSenderAttach();
            MessageProducer producer = session.createProducer(session.createQueue("myQueue"));

            testPeer.expectTransfer(textMessage("before"), nullValue(), new Rejected(), true);
            assertThrows(JMSException.class, () -> producer.send(session.createTextMessage("before")));

            Xid xid = new TestXid(1);
            XAResource resource = session.getXAResource();
            expectXaCoordinatorAttach(testPeer);
            expectXaDeclare(testPeer, xid, TXN_ID_1);
            resource.start(xid, XAResource.TMNOFLAGS);
            resource.end(xid, XAResource.TMSUCCESS);

            testPeer.expectTransfer(textMessage("after"), nullValue(), new Rejected(), true);
            assertThrows(JMSException.class, () -> producer.send(session.createTextMessage("after")));
            testPeer.expectDischarge(TXN_ID_1, true);
            resource.rollback(xid);
            testPeer.expectClose();
            connection.close();
            testPeer.waitForAllHandlersToComplete(1000);
        }
    }

    @Test
    @Timeout(20)
    public void testPersistentSendOutsideBranchHonorsForceAsyncSend() throws Exception {
        try (TestAmqpPeer testPeer = new TestAmqpPeer()) {
            JmsXAConnection connection = createXAConnection(testPeer, "jms.forceAsyncSend=true");
            testPeer.expectBegin();
            XASession session = connection.createXASession();
            testPeer.expectSenderAttach();
            MessageProducer producer = session.createProducer(session.createQueue("myQueue"));
            testPeer.expectTransfer(textMessage("outside"), nullValue(), false, false, null, false);
            producer.send(session.createTextMessage("outside"));
            testPeer.expectClose();
            connection.close();
            testPeer.waitForAllHandlersToComplete(1000);
        }
    }

    @Test
    @Timeout(20)
    public void testErrorCodesOfBranchesInTheWrongState() throws Exception {
        try (TestAmqpPeer testPeer = new TestAmqpPeer()) {
            Xid rollbackOnly = new TestXid(1);
            Xid prepared = new TestXid(2);
            Xid detached = new TestXid(3);

            JmsXAConnection connection = createXAConnection(testPeer);

            testPeer.expectBegin();
            XASession session = connection.createXASession();
            XAResource resource = session.getXAResource();

            expectXaCoordinatorAttach(testPeer);
            expectXaDeclare(testPeer, rollbackOnly, TXN_ID_1);
            resource.start(rollbackOnly, XAResource.TMNOFLAGS);
            resource.end(rollbackOnly, XAResource.TMFAIL);
            assertXaError(XAException.XA_RBROLLBACK, () -> resource.start(rollbackOnly, XAResource.TMJOIN));
            testPeer.expectDischarge(TXN_ID_1, true);
            resource.rollback(rollbackOnly);

            expectXaDeclare(testPeer, prepared, TXN_ID_2);
            expectXaControl(testPeer, XA_PREPARE, TXN_ID_2, new Accepted());
            resource.start(prepared, XAResource.TMNOFLAGS);
            resource.end(prepared, XAResource.TMSUCCESS);
            assertXaError(XAException.XAER_PROTO, () -> resource.start(prepared, XAResource.TMRESUME));
            resource.prepare(prepared);
            assertXaError(XAException.XAER_PROTO, () -> resource.start(prepared, XAResource.TMRESUME));
            assertXaError(XAException.XAER_NOTA, () -> resource.end(new TestXid(4), XAResource.TMSUCCESS));
            expectXaControl(testPeer, XA_COMMIT, xid(prepared), new Accepted());
            resource.commit(prepared, false);

            // The broker rolls back the branch when it detaches the control link.
            Binary txnId3 = new Binary(new byte[] { 9 });
            expectXaDeclare(testPeer, detached, txnId3);
            resource.start(detached, XAResource.TMNOFLAGS);
            testPeer.expectReceiverAttach();
            testPeer.expectLinkFlowRespondWithTransfer(null, null, null, null, new AmqpValueDescribedType("content"), 1);
            testPeer.expectDisposition(false, new TransactionalStateMatcher().withTxnId(equalTo(txnId3)));
            testPeer.remotelyCloseLastCoordinatorLink();
            connection.start();
            MessageConsumer consumer = session.createConsumer(session.createQueue("myQueue"));
            assertNotNull(consumer.receive(3000));
            testPeer.waitForAllHandlersToComplete(2000);
            resource.end(detached, XAResource.TMSUCCESS);
            testPeer.expectDisposition(true, new ModifiedMatcher().withDeliveryFailed(equalTo(true)));
            assertXaError(XAException.XA_RBROLLBACK, () -> resource.prepare(detached));

            assertXaError(XAException.XAER_INVAL, () -> resource.recover(XAResource.TMSUCCESS));

            testPeer.expectClose();
            connection.close();

            testPeer.waitForAllHandlersToComplete(1000);
        }
    }

    @Test
    @Timeout(20)
    public void testAcknowledgementsAfterControlLinkDetachAreGivenBack() throws Exception {
        try (TestAmqpPeer testPeer = new TestAmqpPeer()) {
            Xid xid = new TestXid(1);

            JmsXAConnection connection = createXAConnection(testPeer);
            connection.start();

            testPeer.expectBegin();
            XASession session = connection.createXASession();
            XAResource resource = session.getXAResource();

            expectXaCoordinatorAttach(testPeer);
            expectXaDeclare(testPeer, xid, TXN_ID_1);
            resource.start(xid, XAResource.TMNOFLAGS);

            testPeer.expectReceiverAttach();
            testPeer.expectLinkFlowRespondWithTransfer(null, null, null, null, new AmqpValueDescribedType("content"), 2);
            testPeer.expectDisposition(false, new TransactionalStateMatcher().withTxnId(equalTo(TXN_ID_1)));
            testPeer.remotelyCloseLastCoordinatorLink();
            MessageConsumer consumer = session.createConsumer(session.createQueue("myQueue"));
            assertNotNull(consumer.receive(3000));
            testPeer.waitForAllHandlersToComplete(2000);

            assertNotNull(consumer.receive(3000));

            ModifiedMatcher failed = new ModifiedMatcher().withDeliveryFailed(equalTo(true));
            testPeer.expectDisposition(true, failed);
            testPeer.expectDisposition(true, failed);
            resource.end(xid, XAResource.TMSUCCESS);
            assertXaError(XAException.XA_RBROLLBACK, () -> resource.prepare(xid));
            testPeer.waitForAllHandlersToComplete(1000);

            testPeer.expectClose();
            connection.close();

            testPeer.waitForAllHandlersToComplete(1000);
        }
    }

    @Test
    @Timeout(20)
    public void testRollbackOfBranchRolledBackByControlLinkDetachEndsAssociation() throws Exception {
        try (TestAmqpPeer testPeer = new TestAmqpPeer()) {
            Xid xid = new TestXid(1);

            JmsXAConnection connection = createXAConnection(testPeer);

            testPeer.expectBegin();
            XASession session = connection.createXASession();
            XAResource resource = session.getXAResource();

            testPeer.expectSenderAttach();
            MessageProducer producer = session.createProducer(session.createQueue("myQueue"));

            expectXaCoordinatorAttach(testPeer);
            expectXaDeclare(testPeer, xid, TXN_ID_1);
            testPeer.remotelyCloseLastCoordinatorLink();
            resource.start(xid, XAResource.TMNOFLAGS);
            testPeer.waitForAllHandlersToComplete(2000);

            resource.rollback(xid);

            testPeer.expectTransfer(textMessage("outside"));
            producer.send(session.createTextMessage("outside"));

            testPeer.expectClose();
            connection.close();

            testPeer.waitForAllHandlersToComplete(1000);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    @Timeout(20)
    public void testReleasedSendRollsBackBranch(boolean onePhase) throws Exception {
        try (TestAmqpPeer testPeer = new TestAmqpPeer()) {
            sendInBranch(testPeer, new TransactionalState().setTxnId(TXN_ID_1).setOutcome(new Released()), null, onePhase);
        }
    }

    @Test
    @Timeout(20)
    public void testSendWithoutOutcomeRollsBackBranchAfterTransactionTimeout() throws Exception {
        try (TestAmqpPeer testPeer = new TestAmqpPeer()) {
            sendInBranch(testPeer, null, UnsignedInteger.valueOf(1), false);
        }
    }

    private void sendInBranch(TestAmqpPeer testPeer, TransactionalState outcome, UnsignedInteger timeout, boolean onePhase) throws Exception {
        Xid xid = new TestXid(1);
        JmsXAConnection connection = createXAConnection(testPeer);

        testPeer.expectBegin();
        XASession session = connection.createXASession();
        XAResource resource = session.getXAResource();
        testPeer.expectSenderAttach();
        MessageProducer producer = session.createProducer(session.createQueue("myQueue"));

        expectXaCoordinatorAttach(testPeer, timeout);
        expectXaDeclare(testPeer, xid, TXN_ID_1);
        resource.start(xid, XAResource.TMNOFLAGS);

        testPeer.expectTransfer(textMessage("m1"), new TransactionalStateMatcher().withTxnId(equalTo(TXN_ID_1)),
            false, outcome != null, outcome, true, 0, 200);
        testPeer.expectDischarge(TXN_ID_1, true);
        producer.send(session.createTextMessage("m1"));
        resource.end(xid, XAResource.TMSUCCESS);
        assertXaError(XAException.XA_RBROLLBACK, () -> {
            if (onePhase) {
                resource.commit(xid, true);
            } else {
                resource.prepare(xid);
            }
        });

        testPeer.expectClose();
        connection.close();

        testPeer.waitForAllHandlersToComplete(1000);
    }

    @Test
    @Timeout(20)
    public void testControlLinkDetachDuringPrepareRollsBackBranch() throws Exception {
        try (TestAmqpPeer testPeer = new TestAmqpPeer()) {
            Xid xid = new TestXid(1);

            JmsXAConnection connection = createXAConnection(testPeer);

            testPeer.expectBegin();
            XASession session = connection.createXASession();
            XAResource resource = session.getXAResource();

            expectXaCoordinatorAttach(testPeer);
            expectXaDeclare(testPeer, xid, TXN_ID_1);
            resource.start(xid, XAResource.TMNOFLAGS);
            resource.end(xid, XAResource.TMSUCCESS);

            testPeer.expectTransfer(new ControlMatcher(XA_PREPARE, TXN_ID_1), nullValue(), false, false, null, false);
            testPeer.remotelyCloseLastCoordinatorLink();
            assertXaError(XAException.XA_RBROLLBACK, () -> resource.prepare(xid));

            testPeer.expectClose();
            connection.close();

            testPeer.waitForAllHandlersToComplete(1000);
        }
    }

    @Test
    @Timeout(20)
    public void testEndOfSuspendedBranch() throws Exception {
        try (TestAmqpPeer testPeer = new TestAmqpPeer()) {
            Xid succeeded = new TestXid(1);
            Xid failed = new TestXid(2);

            JmsXAConnection connection = createXAConnection(testPeer);

            testPeer.expectBegin();
            XASession session = connection.createXASession();
            XAResource resource = session.getXAResource();

            expectXaCoordinatorAttach(testPeer);
            expectXaDeclare(testPeer, succeeded, TXN_ID_1);
            resource.start(succeeded, XAResource.TMNOFLAGS);
            resource.end(succeeded, XAResource.TMSUSPEND);
            assertXaError(XAException.XAER_PROTO, () -> resource.end(succeeded, XAResource.TMSUSPEND));
            resource.end(succeeded, XAResource.TMSUCCESS);

            expectXaControl(testPeer, XA_PREPARE, TXN_ID_1, new Accepted());
            assertEquals(XAResource.XA_OK, resource.prepare(succeeded));

            expectXaDeclare(testPeer, failed, TXN_ID_2);
            resource.start(failed, XAResource.TMNOFLAGS);
            resource.end(failed, XAResource.TMSUSPEND);
            resource.end(failed, XAResource.TMFAIL);

            testPeer.expectDischarge(TXN_ID_2, true);
            assertXaError(XAException.XA_RBROLLBACK, () -> resource.prepare(failed));

            testPeer.expectClose();
            connection.close();

            testPeer.waitForAllHandlersToComplete(1000);
        }
    }

    @Test
    @Timeout(20)
    public void testUnexpectedRepliesFailXaRequests() throws Exception {
        try (TestAmqpPeer testPeer = new TestAmqpPeer()) {
            Xid notPrepared = new TestXid(1);
            Xid prepared = new TestXid(2);

            JmsXAConnection connection = createXAConnection(testPeer);

            testPeer.expectBegin();
            XASession session = connection.createXASession();
            XAResource resource = session.getXAResource();

            expectXaCoordinatorAttach(testPeer);
            expectXaDeclare(testPeer, notPrepared, TXN_ID_1);
            expectXaControl(testPeer, XA_PREPARE, TXN_ID_1, new Released());
            resource.start(notPrepared, XAResource.TMNOFLAGS);
            resource.end(notPrepared, XAResource.TMSUCCESS);
            assertXaError(XAException.XAER_RMERR, () -> resource.prepare(notPrepared));

            expectXaDeclare(testPeer, prepared, TXN_ID_2);
            expectXaControl(testPeer, XA_PREPARE, TXN_ID_2, new Accepted());
            expectXaControl(testPeer, XA_COMMIT, xid(prepared), new Released());
            resource.start(prepared, XAResource.TMNOFLAGS);
            resource.end(prepared, XAResource.TMSUCCESS);
            resource.prepare(prepared);
            assertXaError(XAException.XA_RETRY, () -> resource.commit(prepared, false));

            testPeer.expectTransfer(new ControlMatcher(XA_RECOVER), nullValue(), new Accepted(), true);
            assertXaError(XAException.XAER_RMERR, () -> resource.recover(XAResource.TMSTARTRSCAN));

            testPeer.expectClose();
            connection.close();

            testPeer.waitForAllHandlersToComplete(1000);
        }
    }

    @Test
    @Timeout(20)
    public void testXaRequestsFailWhileOffline() throws Exception {
        try (TestAmqpPeer testPeer = new TestAmqpPeer()) {
            Xid xid = new TestXid(1);

            testPeer.expectSaslAnonymous();
            testPeer.expectOpen();
            testPeer.expectBegin();
            testPeer.expectBegin();
            expectXaCoordinatorAttach(testPeer);
            expectXaDeclare(testPeer, xid, TXN_ID_1);
            expectXaControl(testPeer, XA_PREPARE, TXN_ID_1, new Accepted());
            testPeer.dropAfterLastHandler();

            JmsXAConnection connection = createFailoverXAConnection("failover.initialReconnectDelay=60000", testPeer);
            CountDownLatch interrupted = new CountDownLatch(1);
            connection.addConnectionListener(new JmsDefaultConnectionListener() {
                @Override
                public void onConnectionInterrupted(URI remoteURI) {
                    interrupted.countDown();
                }
            });
            XASession session = connection.createXASession();
            XAResource resource = session.getXAResource();

            resource.start(xid, XAResource.TMNOFLAGS);
            resource.end(xid, XAResource.TMSUCCESS);
            resource.prepare(xid);
            assertTrue(interrupted.await(5, TimeUnit.SECONDS), "Should lose the connection");

            assertXaError(XAException.XAER_RMFAIL, () -> resource.commit(xid, false));
            assertXaError(XAException.XAER_RMFAIL, () -> resource.rollback(xid));
            assertXaError(XAException.XAER_RMFAIL, () -> resource.forget(xid));
            assertXaError(XAException.XAER_RMFAIL, () -> resource.recover(XAResource.TMSTARTRSCAN));
            assertXaError(XAException.XAER_RMFAIL, resource::getTransactionTimeout);

            connection.close();
        }
    }

    @Test
    @Timeout(20)
    public void testXaRequestsTimeOutWhenRequestTimeoutIsInfinite() throws Exception {
        try (TestAmqpPeer testPeer = new TestAmqpPeer()) {
            Xid late = new TestXid(1);
            Xid notPrepared = new TestXid(2);
            Xid prepared = new TestXid(3);

            JmsXAConnection connection = createXAConnection(testPeer, "jms.xaRequestTimeout=500");

            testPeer.expectBegin();
            XASession session = connection.createXASession();
            XAResource resource = session.getXAResource();

            expectXaCoordinatorAttach(testPeer);
            testPeer.expectTransfer(new ControlMatcher(DECLARE, xid(late)), nullValue(), false, true,
                new Declared().setTxnId(TXN_ID_1), true, 0, 700);
            // The broker holds the late branch as the open transaction of the session.
            testPeer.expectDischarge(TXN_ID_1, true);
            assertXaError(XAException.XAER_RMFAIL, () -> resource.start(late, XAResource.TMNOFLAGS));
            testPeer.waitForAllHandlersToComplete(2000);

            testPeer.expectSenderAttach();
            MessageProducer producer = session.createProducer(session.createQueue("myQueue"));
            testPeer.expectTransfer(textMessage("outside"));
            producer.send(session.createTextMessage("outside"));

            expectXaDeclare(testPeer, notPrepared, TXN_ID_2);
            resource.start(notPrepared, XAResource.TMNOFLAGS);
            resource.end(notPrepared, XAResource.TMSUCCESS);
            testPeer.expectTransfer(new ControlMatcher(XA_PREPARE, TXN_ID_2), nullValue(), false, false, null, false);
            assertXaError(XAException.XAER_RMFAIL, () -> resource.prepare(notPrepared));

            Binary txnId3 = new Binary(new byte[] { 9 });
            expectXaDeclare(testPeer, prepared, txnId3);
            expectXaControl(testPeer, XA_PREPARE, txnId3, new Accepted());
            resource.start(prepared, XAResource.TMNOFLAGS);
            resource.end(prepared, XAResource.TMSUCCESS);
            resource.prepare(prepared);
            testPeer.expectTransfer(new ControlMatcher(XA_COMMIT, xid(prepared)), nullValue(), false, false, null, false);
            assertXaError(XAException.XA_RETRY, () -> resource.commit(prepared, false));

            testPeer.expectClose();
            connection.close();

            testPeer.waitForAllHandlersToComplete(1000);
        }
    }

    @Test
    @Timeout(20)
    public void testConcurrentXaRequestsWaitForOneCoordinatorAttach() throws Exception {
        try (TestAmqpPeer testPeer = new TestAmqpPeer()) {
            Xid xid = new TestXid(1);

            JmsXAConnection connection = createXAConnection(testPeer, "jms.xaRequestTimeout=5000");

            testPeer.expectBegin();
            XASession session = connection.createXASession();
            XAResource resource = session.getXAResource();

            expectXaCoordinatorAttach(testPeer, UnsignedInteger.valueOf(1800), 500);
            testPeer.expectTransfer(new ControlMatcher(XA_RECOVER), nullValue(), recovered(XIDS, MORE, xid, false), true);

            ExecutorService executor = Executors.newSingleThreadExecutor();
            try {
                Future<Xid[]> recovered = executor.submit(() -> resource.recover(XAResource.TMSTARTRSCAN));
                assertEquals(1800, resource.getTransactionTimeout());
                assertEquals(1, recovered.get(3, TimeUnit.SECONDS).length);
            } finally {
                executor.shutdownNow();
            }

            testPeer.expectClose();
            connection.close();

            testPeer.waitForAllHandlersToComplete(1000);
        }
    }

    @Test
    @Timeout(20)
    public void testRecoverReadsEveryPage() throws Exception {
        try (TestAmqpPeer testPeer = new TestAmqpPeer()) {
            Xid first = new TestXid(1);
            Xid second = new TestXid(2);

            JmsXAConnection connection = createXAConnection(testPeer);

            testPeer.expectBegin();
            XASession session = connection.createXASession();
            XAResource resource = session.getXAResource();

            expectXaCoordinatorAttach(testPeer);
            testPeer.expectTransfer(new ControlMatcher(XA_RECOVER), nullValue(), recovered(XIDS, MORE, first, true), true);
            expectXaControl(testPeer, XA_RECOVER, xid(first), recovered(XIDS, MORE, second, false));
            Xid[] xids = resource.recover(XAResource.TMSTARTRSCAN);
            assertEquals(2, xids.length);
            assertXidEquals(first, xids[0]);
            assertXidEquals(second, xids[1]);
            assertEquals(0, resource.recover(XAResource.TMENDRSCAN).length);

            Modified reservedKeys = recovered(Symbol.valueOf("rabbitmq:xids"), Symbol.valueOf("rabbitmq:more"), first, false);
            testPeer.expectTransfer(new ControlMatcher(XA_RECOVER), nullValue(), reservedKeys, true);
            assertXaError(XAException.XAER_RMERR, () -> resource.recover(XAResource.TMSTARTRSCAN));

            testPeer.expectClose();
            connection.close();

            testPeer.waitForAllHandlersToComplete(1000);
        }
    }

    @Test
    @Timeout(20)
    public void testCompletingAnotherBranchKeepsTheAssociation() throws Exception {
        try (TestAmqpPeer testPeer = new TestAmqpPeer()) {
            Xid toCommit = new TestXid(1);
            Xid toRollback = new TestXid(2);
            Xid associated = new TestXid(3);
            Binary txnId3 = new Binary(new byte[] { 9 });

            JmsXAConnection connection = createXAConnection(testPeer);

            testPeer.expectBegin();
            XASession session = connection.createXASession();
            XAResource resource = session.getXAResource();
            testPeer.expectSenderAttach();
            MessageProducer producer = session.createProducer(session.createQueue("myQueue"));

            expectXaCoordinatorAttach(testPeer);
            for (Xid xid : new Xid[] { toCommit, toRollback }) {
                Binary txnId = xid == toCommit ? TXN_ID_1 : TXN_ID_2;
                expectXaDeclare(testPeer, xid, txnId);
                resource.start(xid, XAResource.TMNOFLAGS);
                resource.end(xid, XAResource.TMSUCCESS);
                expectXaControl(testPeer, XA_PREPARE, txnId, new Accepted());
                assertEquals(XAResource.XA_OK, resource.prepare(xid));
            }
            expectXaDeclare(testPeer, associated, txnId3);
            resource.start(associated, XAResource.TMNOFLAGS);

            expectXaControl(testPeer, XA_COMMIT, xid(toCommit), new Accepted());
            resource.commit(toCommit, false);
            expectXaControl(testPeer, XA_ROLLBACK, xid(toRollback), new Accepted());
            resource.rollback(toRollback);

            TransactionalState accepted = new TransactionalState().setTxnId(txnId3).setOutcome(new Accepted());
            testPeer.expectTransfer(textMessage("associated"),
                new TransactionalStateMatcher().withTxnId(equalTo(txnId3)), accepted, true);
            producer.send(session.createTextMessage("associated"));

            testPeer.expectClose();
            connection.close();

            testPeer.waitForAllHandlersToComplete(1000);
        }
    }

    //----- Test support -----------------------------------------------------//

    private interface XaCall {
        void run() throws XAException;
    }

    private static void assertXaError(int errorCode, XaCall call) {
        XAException failure = assertThrows(XAException.class, call::run);
        assertEquals(errorCode, failure.errorCode);
    }

    private JmsXAConnection createXAConnection(TestAmqpPeer peer) throws Exception {
        return createXAConnection(peer, null);
    }

    private JmsXAConnection createXAConnection(TestAmqpPeer peer, String options) throws Exception {
        peer.expectSaslPlain("guest", "guest");
        peer.expectOpen();
        peer.expectBegin();

        String uri = testFixture.buildURI(peer, false, options);
        JmsXAConnection connection = (JmsXAConnection) new JmsConnectionFactory(uri).createXAConnection("guest", "guest");
        connection.setClientID("clientName");
        return connection;
    }

    private JmsXAConnection createFailoverXAConnection(String options, TestAmqpPeer... peers) throws Exception {
        List<String> uris = new ArrayList<>();
        for (TestAmqpPeer peer : peers) {
            uris.add("amqp://localhost:" + peer.getServerPort());
        }
        String uri = "failover:(" + String.join(",", uris) + ")?failover.maxReconnectAttempts=10"
            + (options == null ? "" : "&" + options);
        return (JmsXAConnection) new JmsConnectionFactory(uri).createXAConnection();
    }

    private static CountDownLatch awaitRestored(JmsConnection connection) {
        CountDownLatch restored = new CountDownLatch(1);
        connection.addConnectionListener(new JmsDefaultConnectionListener() {
            @Override
            public void onConnectionRestored(URI remoteURI) {
                restored.countDown();
            }
        });
        return restored;
    }

    private static void expectXaCoordinatorAttach(TestAmqpPeer peer) {
        CoordinatorMatcher coordinator = new CoordinatorMatcher()
            .withCapabilities(arrayContaining(TxnCapability.LOCAL_TXN, XA_CAPABILITY));
        peer.expectSenderAttach(coordinator, false, false);
    }

    private static void expectXaCoordinatorAttach(TestAmqpPeer peer, Object timeout) {
        expectXaCoordinatorAttach(peer, timeout, 0);
    }

    private static void expectXaCoordinatorAttach(TestAmqpPeer peer, Object timeout, long responseDelay) {
        CoordinatorMatcher coordinator = new CoordinatorMatcher()
            .withCapabilities(arrayContaining(TxnCapability.LOCAL_TXN, XA_CAPABILITY));
        AttachMatcher attach = new AttachMatcher()
            .withRole(equalTo(Role.SENDER)).withTarget(coordinator);
        AttachFrame reply = new AttachFrame().setRole(Role.RECEIVER)
            .setSndSettleMode(SenderSettleMode.UNSETTLED).setRcvSettleMode(ReceiverSettleMode.FIRST);
        if (timeout != null) {
            Map<Symbol, Object> properties = new HashMap<>();
            properties.put(Symbol.valueOf("rabbitmq:transaction-timeout"), timeout);
            reply.setProperties(properties);
        }
        peer.expectSenderAttach(attach, reply, false, false, responseDelay > 0, responseDelay, 100, null, null);
    }

    private static void expectXaDeclare(TestAmqpPeer peer, Xid xid, Binary txnId) {
        peer.expectTransfer(new ControlMatcher(DECLARE, xid(xid)), nullValue(), new Declared().setTxnId(txnId), true);
    }

    private static void expectXaControl(TestAmqpPeer peer, Object descriptor, Object field, ListDescribedType reply) {
        peer.expectTransfer(new ControlMatcher(descriptor, field), nullValue(), reply, true);
    }

    private static List<Object> xid(Xid xid) {
        return Arrays.asList(XID, xidFields(xid));
    }

    private static List<Object> xidFields(Xid xid) {
        return Arrays.asList(xid.getFormatId(),
            new Binary(xid.getGlobalTransactionId()), new Binary(xid.getBranchQualifier()));
    }

    private static Modified recovered(Symbol xidsKey, Symbol moreKey, Xid xid, boolean more) {
        Map<Symbol, Object> annotations = new HashMap<>();
        annotations.put(xidsKey, Arrays.asList(xidFields(xid)));
        annotations.put(moreKey, more);
        return new Modified().setMessageAnnotations(annotations);
    }

    private static void assertXidEquals(Xid expected, Xid actual) {
        assertEquals(expected.getFormatId(), actual.getFormatId());
        assertArrayEquals(expected.getGlobalTransactionId(), actual.getGlobalTransactionId());
        assertArrayEquals(expected.getBranchQualifier(), actual.getBranchQualifier());
    }

    private static TransferPayloadCompositeMatcher textMessage(String text) {
        TransferPayloadCompositeMatcher matcher = new TransferPayloadCompositeMatcher();
        matcher.setHeadersMatcher(new MessageHeaderSectionMatcher(true));
        matcher.setMessageAnnotationsMatcher(new MessageAnnotationsSectionMatcher(true));
        matcher.setPropertiesMatcher(new MessagePropertiesSectionMatcher(true));
        matcher.setMessageContentMatcher(new EncodedAmqpValueMatcher(text));
        return matcher;
    }

    /**
     * Matches the amqp-value body of a message on the coordinator link, with the described
     * types it contains written as lists of descriptor and fields.
     */
    private static final class ControlMatcher extends TypeSafeMatcher<Binary> {

        private final List<Object> expected;

        private ControlMatcher(Object descriptor, Object... fields) {
            this.expected = Arrays.asList(descriptor, Arrays.asList(fields));
        }

        @Override
        protected boolean matchesSafely(Binary payload) {
            Data data = Data.Factory.create();
            data.decode(payload.asByteBuffer());
            return expected.equals(normalize(data.getDescribedType().getDescribed()));
        }

        private static Object normalize(Object value) {
            if (value instanceof DescribedType) {
                DescribedType described = (DescribedType) value;
                return Arrays.asList(described.getDescriptor(), normalize(described.getDescribed()));
            }
            if (value instanceof List) {
                List<Object> result = new ArrayList<>();
                for (Object element : (List<?>) value) {
                    result.add(normalize(element));
                }
                return result;
            }
            return value;
        }

        @Override
        public void describeTo(Description description) {
            description.appendText("a control message ").appendValue(expected);
        }

        @Override
        protected void describeMismatchSafely(Binary payload, Description description) {
            Data data = Data.Factory.create();
            data.decode(payload.asByteBuffer());
            description.appendText("was ").appendValue(normalize(data.getDescribedType().getDescribed()));
        }
    }

    private static final class TestXid implements Xid {

        private final byte[] globalTransactionId;
        private final byte[] branchQualifier;

        private TestXid(int id) {
            this.globalTransactionId = new byte[] { (byte) id };
            this.branchQualifier = new byte[] { (byte) id, 0 };
        }

        @Override
        public int getFormatId() {
            return 1;
        }

        @Override
        public byte[] getGlobalTransactionId() {
            return globalTransactionId;
        }

        @Override
        public byte[] getBranchQualifier() {
            return branchQualifier;
        }
    }
}
