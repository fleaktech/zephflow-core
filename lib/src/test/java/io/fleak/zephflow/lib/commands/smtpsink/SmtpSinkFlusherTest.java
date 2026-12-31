/**
 * Copyright 2025 Fleak Tech Inc.
 *
 * <p>Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file
 * except in compliance with the License. You may obtain a copy of the License at
 *
 * <p>http://www.apache.org/licenses/LICENSE-2.0
 *
 * <p>Unless required by applicable law or agreed to in writing, software distributed under the
 * License is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either
 * express or implied. See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.fleak.zephflow.lib.commands.smtpsink;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mockStatic;

import io.fleak.zephflow.api.ErrorOutput;
import io.fleak.zephflow.api.structure.FleakData;
import io.fleak.zephflow.api.structure.RecordFleakData;
import io.fleak.zephflow.lib.commands.sink.DestinationFailureException;
import io.fleak.zephflow.lib.commands.sink.SimpleSinkCommand;
import jakarta.mail.AuthenticationFailedException;
import jakarta.mail.Message;
import jakarta.mail.MessagingException;
import jakarta.mail.SendFailedException;
import jakarta.mail.Session;
import jakarta.mail.Transport;
import jakarta.mail.internet.InternetAddress;
import jakarta.mail.internet.MimeMessage;
import java.net.ConnectException;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import org.eclipse.angus.mail.smtp.SMTPAddressFailedException;
import org.eclipse.angus.mail.smtp.SMTPSendFailedException;
import org.eclipse.angus.mail.smtp.SMTPSenderFailedException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;

class SmtpSinkFlusherTest {

  private Session session;
  private SmtpSinkFlusher flusher;

  @BeforeEach
  void setUp() {
    Properties props = new Properties();
    props.setProperty("mail.smtp.host", "localhost");
    props.setProperty("mail.smtp.port", "25");
    session = Session.getInstance(props);
    flusher = new SmtpSinkFlusher(session, "user", "pass");
  }

  @Test
  void testCreateMimeMessage() throws Exception {
    PreparedEmail email =
        new PreparedEmail(
            "from@test.com",
            List.of("to@test.com"),
            List.of("cc@test.com"),
            "Test Subject",
            "Hello World",
            "text/plain");

    MimeMessage message = flusher.createMimeMessage(email);

    assertEquals("from@test.com", ((InternetAddress) message.getFrom()[0]).getAddress());
    assertEquals(
        "to@test.com",
        ((InternetAddress) message.getRecipients(Message.RecipientType.TO)[0]).getAddress());
    assertEquals(
        "cc@test.com",
        ((InternetAddress) message.getRecipients(Message.RecipientType.CC)[0]).getAddress());
    assertEquals("Test Subject", message.getSubject());
  }

  @Test
  void testCreateMimeMessageWithMultipleRecipients() throws Exception {
    PreparedEmail email =
        new PreparedEmail(
            "from@test.com",
            List.of("to1@test.com", "to2@test.com"),
            List.of("cc1@test.com", "cc2@test.com"),
            "Multi Recipient",
            "Body",
            "text/plain");

    MimeMessage message = flusher.createMimeMessage(email);

    assertEquals(2, message.getRecipients(Message.RecipientType.TO).length);
    assertEquals(2, message.getRecipients(Message.RecipientType.CC).length);
    assertEquals(
        "to1@test.com",
        ((InternetAddress) message.getRecipients(Message.RecipientType.TO)[0]).getAddress());
    assertEquals(
        "to2@test.com",
        ((InternetAddress) message.getRecipients(Message.RecipientType.TO)[1]).getAddress());
  }

  @Test
  void testCreateMimeMessageWithNullCc() throws Exception {
    PreparedEmail email =
        new PreparedEmail(
            "from@test.com", List.of("to@test.com"), null, "No CC", "Body", "text/plain");

    MimeMessage message = flusher.createMimeMessage(email);

    assertNull(message.getRecipients(Message.RecipientType.CC));
  }

  @Test
  void testCreateMimeMessageWithEmptyCc() throws Exception {
    PreparedEmail email =
        new PreparedEmail(
            "from@test.com", List.of("to@test.com"), List.of(), "Empty CC", "Body", "text/html");

    MimeMessage message = flusher.createMimeMessage(email);

    assertNull(message.getRecipients(Message.RecipientType.CC));
  }

  /**
   * The size used to be {@code body().length()} — a Java char count, which under-reports non-ASCII
   * mail and ignored the subject entirely.
   */
  @Test
  void messageSizeCountsUtf8BytesOfSubjectAndBody() {
    // "Grüße" is 5 chars / 7 UTF-8 bytes; "日本語" is 3 chars / 9 UTF-8 bytes.
    PreparedEmail email =
        new PreparedEmail(
            "from@test.com", List.of("to@test.com"), List.of(), "Grüße", "日本語", "text/plain");

    assertEquals(7 + 9, SmtpSinkFlusher.messageSizeBytes(email));
  }

  @Test
  void messageSizeToleratesNullSubjectAndBody() {
    PreparedEmail email =
        new PreparedEmail(
            "from@test.com", List.of("to@test.com"), List.of(), null, null, "text/plain");

    assertEquals(0, SmtpSinkFlusher.messageSizeBytes(email));
  }

  @Test
  void testFlushEmptyEvents() throws Exception {
    SimpleSinkCommand.PreparedInputEvents<PreparedEmail> emptyEvents =
        new SimpleSinkCommand.PreparedInputEvents<>();

    SimpleSinkCommand.FlushResult result =
        flusher.flush(emptyEvents, Map.of("callingUser", "test"));

    assertEquals(0, result.successCount());
    assertEquals(0, result.flushedDataSize());
    assertEquals(0, result.errorOutputList().size());
  }

  @Test
  void testClosedFlusherThrowsException() {
    flusher.close();

    SimpleSinkCommand.PreparedInputEvents<PreparedEmail> events =
        new SimpleSinkCommand.PreparedInputEvents<>();
    RecordFleakData rawEvent = (RecordFleakData) FleakData.wrap(Map.of("key", "value"));
    PreparedEmail email =
        new PreparedEmail(
            "from@test.com", List.of("to@test.com"), List.of(), "Subject", "Body", "text/plain");
    events.add(rawEvent, email);

    assertThrows(
        IllegalStateException.class, () -> flusher.flush(events, Map.of("callingUser", "test")));
  }

  @Test
  void testFlushWithSendFailure() throws Exception {
    SimpleSinkCommand.PreparedInputEvents<PreparedEmail> events =
        new SimpleSinkCommand.PreparedInputEvents<>();
    RecordFleakData rawEvent = (RecordFleakData) FleakData.wrap(Map.of("key", "value"));
    PreparedEmail email =
        new PreparedEmail(
            "from@test.com", List.of("to@test.com"), List.of(), "Subject", "Body", "text/plain");
    events.add(rawEvent, email);

    SimpleSinkCommand.FlushResult result = flusher.flush(events, Map.of("callingUser", "test"));

    assertEquals(1, result.errorOutputList().size());
    assertTrue(result.errorOutputList().stream().allMatch(ErrorOutput::destinationFailure));
    assertEquals(0, result.successCount());
  }

  @Test
  void flushNowThrowsWhenTheServerCannotBeReachedMidBatch() {
    MessagingException refused =
        new MessagingException("Could not connect to SMTP host", new ConnectException("refused"));
    try (MockedStatic<Transport> transport = mockStatic(Transport.class)) {
      transport
          .when(() -> Transport.send(any(Message.class), anyString(), anyString()))
          .thenAnswer(invocation -> null)
          .thenThrow(refused);

      DestinationFailureException failure =
          assertThrows(
              DestinationFailureException.class,
              () -> flusher.flushNow(emails("a@test.com", "b@test.com"), Map.of()));

      assertSame(refused, failure.getCause());
    }
  }

  @Test
  void flushNowThrowsOnATemporaryRejection() {
    SMTPSendFailedException later =
        new SMTPSendFailedException("DATA", 451, "451 try again later", null, null, null, null);
    try (MockedStatic<Transport> transport = mockStatic(Transport.class)) {
      transport
          .when(() -> Transport.send(any(Message.class), anyString(), anyString()))
          .thenThrow(later);

      DestinationFailureException failure =
          assertThrows(
              DestinationFailureException.class,
              () -> flusher.flushNow(emails("a@test.com"), Map.of()));

      assertSame(later, failure.getCause());
    }
  }

  @Test
  void flushNowThrowsWhenTheServerRefusesTheLogin() {
    AuthenticationFailedException denied = new AuthenticationFailedException("535 bad credentials");
    try (MockedStatic<Transport> transport = mockStatic(Transport.class)) {
      transport
          .when(() -> Transport.send(any(Message.class), anyString(), anyString()))
          .thenThrow(denied);

      DestinationFailureException failure =
          assertThrows(
              DestinationFailureException.class,
              () -> flusher.flushNow(emails("a@test.com"), Map.of()));

      assertSame(denied, failure.getCause());
    }
  }

  @Test
  void flushNowReturnsAnEmailTheServerRejectsPermanently() throws Exception {
    SendFailedException noSuchUser =
        new SendFailedException(
            "Invalid Addresses",
            new SMTPAddressFailedException(
                new InternetAddress("b@test.com"), "RCPT TO", 550, "550 no such user"));
    SimpleSinkCommand.PreparedInputEvents<PreparedEmail> events =
        emails("a@test.com", "b@test.com");
    try (MockedStatic<Transport> transport = mockStatic(Transport.class)) {
      transport
          .when(() -> Transport.send(any(Message.class), anyString(), anyString()))
          .thenAnswer(invocation -> null)
          .thenThrow(noSuchUser);

      SimpleSinkCommand.FlushResult result = flusher.flushNow(events, Map.of());

      assertEquals(
          new SimpleSinkCommand.FlushResult(
              1,
              SmtpSinkFlusher.messageSizeBytes(events.preparedList().getFirst()),
              List.of(
                  new ErrorOutput(
                      events.rawAndPreparedList().get(1).getLeft(),
                      "SMTP server rejected the email (SMTP 550)"))),
          result);
    }
  }

  @Test
  void flushNowThrowsWhenTheServerRefusesTheSender() {
    SendFailedException senderRefused =
        new SendFailedException(
            "Sender refused",
            new SMTPSenderFailedException(
                new InternetAddress(), "MAIL FROM", 550, "550 5.7.1 sender not allowed"));
    try (MockedStatic<Transport> transport = mockStatic(Transport.class)) {
      transport
          .when(() -> Transport.send(any(Message.class), anyString(), anyString()))
          .thenThrow(senderRefused);

      DestinationFailureException failure =
          assertThrows(
              DestinationFailureException.class,
              () -> flusher.flushNow(emails("a@test.com"), Map.of()));

      assertSame(senderRefused, failure.getCause());
    }
  }

  @Test
  void flushNowReturnsAnEmailWithTooManyRecipients() throws Exception {
    SendFailedException tooMany =
        new SendFailedException(
            "Invalid Addresses",
            new SMTPAddressFailedException(
                new InternetAddress("a@test.com"),
                "RCPT TO",
                452,
                "452 4.5.3 Too many recipients"));
    SimpleSinkCommand.PreparedInputEvents<PreparedEmail> events = emails("a@test.com");
    try (MockedStatic<Transport> transport = mockStatic(Transport.class)) {
      transport
          .when(() -> Transport.send(any(Message.class), anyString(), anyString()))
          .thenThrow(tooMany);

      SimpleSinkCommand.FlushResult result = flusher.flushNow(events, Map.of());

      assertEquals(
          new SimpleSinkCommand.FlushResult(
              0,
              0,
              List.of(
                  new ErrorOutput(
                      events.rawAndPreparedList().getFirst().getLeft(),
                      "SMTP server rejected the email (SMTP 452)"))),
          result);
    }
  }

  private static SimpleSinkCommand.PreparedInputEvents<PreparedEmail> emails(String... recipients) {
    SimpleSinkCommand.PreparedInputEvents<PreparedEmail> events =
        new SimpleSinkCommand.PreparedInputEvents<>();
    for (String recipient : recipients) {
      events.add(
          (RecordFleakData) FleakData.wrap(Map.of("to", recipient)),
          new PreparedEmail(
              "from@test.com", List.of(recipient), List.of(), "Subject", "Body", "text/plain"));
    }
    return events;
  }

  private static DestinationFailureException flushNowFailure(Exception sendFailure) {
    SmtpSinkFlusher smtp = new SmtpSinkFlusher(smtpSession(), "user", "pass");
    try (MockedStatic<Transport> transport = mockStatic(Transport.class)) {
      transport
          .when(() -> Transport.send(any(Message.class), anyString(), anyString()))
          .thenThrow(sendFailure);
      return assertThrows(
          DestinationFailureException.class, () -> smtp.flushNow(emails("a@test.com"), Map.of()));
    }
  }

  private static Session smtpSession() {
    Properties props = new Properties();
    props.setProperty("mail.smtp.host", "localhost");
    return Session.getInstance(props);
  }

  private static SendFailedException recipientRejected() throws Exception {
    return new SendFailedException(
        "Invalid Addresses",
        new SMTPAddressFailedException(
            new InternetAddress("a@test.com"),
            "RCPT TO",
            550,
            "550 5.1.1 <a@test.com>: Recipient address rejected at mx.collector.internal.example"));
  }

  @Test
  void destinationFailuresNameTheReplyCodeInsteadOfTheServerMessage() {
    assertEquals(
        List.of("SMTP send failed", "SMTP send failed (SMTP 451)", "SMTP server refused the login"),
        List.of(
            flushNowFailure(
                    new MessagingException(
                        "Couldn't connect to host, port: smtp.collector.internal.example, 587;"
                            + " timeout -1",
                        new ConnectException("Connection refused")))
                .getMessage(),
            flushNowFailure(
                    new SMTPSendFailedException(
                        "DATA",
                        451,
                        "451 4.3.0 Try again later at mx.collector.internal.example",
                        null,
                        null,
                        null,
                        null))
                .getMessage(),
            flushNowFailure(
                    new AuthenticationFailedException(
                        "535 5.7.8 Authentication failed for collector@collector.internal.example"))
                .getMessage()));
  }

  @Test
  void aRejectedEmailNamesTheReplyCodeInsteadOfTheServerMessage() throws Exception {
    SendFailedException rejected = recipientRejected();
    SimpleSinkCommand.PreparedInputEvents<PreparedEmail> events = emails("a@test.com");
    try (MockedStatic<Transport> transport = mockStatic(Transport.class)) {
      transport
          .when(() -> Transport.send(any(Message.class), anyString(), anyString()))
          .thenThrow(rejected);

      SimpleSinkCommand.FlushResult flushedNow = flusher.flushNow(events, Map.of());
      SimpleSinkCommand.FlushResult flushed = flusher.flush(events, Map.of());

      List<ErrorOutput> expected =
          List.of(
              new ErrorOutput(
                  events.rawAndPreparedList().getFirst().getLeft(),
                  "SMTP server rejected the email (SMTP 550)"));
      assertEquals(
          List.of(expected, expected),
          List.of(flushedNow.errorOutputList(), flushed.errorOutputList()));
    }
  }

  @Test
  void anInvalidAddressQuotesNoneOfTheAddressParsersText() throws Exception {
    SimpleSinkCommand.PreparedInputEvents<PreparedEmail> events = emails("not an address@@");
    List<ErrorOutput> expected =
        List.of(
            new ErrorOutput(
                events.rawAndPreparedList().getFirst().getLeft(),
                "The email has an invalid address"));

    assertEquals(
        List.of(expected, expected),
        List.of(
            flusher.flushNow(events, Map.of()).errorOutputList(),
            flusher.flush(events, Map.of()).errorOutputList()));
  }
}
