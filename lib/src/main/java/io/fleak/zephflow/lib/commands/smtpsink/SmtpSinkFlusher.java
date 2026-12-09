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

import io.fleak.zephflow.api.ErrorOutput;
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
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.tuple.Pair;
import org.eclipse.angus.mail.smtp.SMTPAddressFailedException;
import org.eclipse.angus.mail.smtp.SMTPSendFailedException;
import org.eclipse.angus.mail.smtp.SMTPSenderFailedException;

@Slf4j
public class SmtpSinkFlusher implements SimpleSinkCommand.Flusher<PreparedEmail> {

  private final Session session;
  private final String username;
  private final String password;
  private volatile boolean closed = false;

  public SmtpSinkFlusher(Session session, String username, String password) {
    this.session = session;
    this.username = username;
    this.password = password;
  }

  @Override
  public SimpleSinkCommand.FlushResult flush(
      SimpleSinkCommand.PreparedInputEvents<PreparedEmail> preparedInputEvents,
      Map<String, String> metricTags)
      throws Exception {
    return flushInternal(preparedInputEvents, false);
  }

  @Override
  public SimpleSinkCommand.FlushResult flushBounded(
      SimpleSinkCommand.PreparedInputEvents<PreparedEmail> preparedInputEvents,
      Map<String, String> metricTags,
      io.fleak.zephflow.api.execution.ExecutionHooks hooks)
      throws Exception {
    SimpleSinkCommand.requireBoundedWriteAllowed(preparedInputEvents.preparedList().size(), hooks);
    return flushInternal(preparedInputEvents, true);
  }

  /**
   * Stops at the first email the server could not take for a reason other than the email and
   * throws: it cannot be reached, it refuses the login, or it replies with a temporary 4xx code (or
   * 530/535, which are about the login). Emails it rejects with another permanent 5xx reply, such
   * as an unknown recipient or a message too large, and emails that cannot be built, such as one
   * with an invalid address, come back as error results.
   */
  @Override
  public SimpleSinkCommand.FlushResult flushNow(
      SimpleSinkCommand.PreparedInputEvents<PreparedEmail> preparedInputEvents,
      Map<String, String> metricTags) {
    if (closed) {
      throw new IllegalStateException("SmtpSinkFlusher is closed");
    }
    List<ErrorOutput> errorOutputs = new ArrayList<>();
    int sentCount = 0;
    long totalSize = 0;
    for (Pair<RecordFleakData, PreparedEmail> pair : preparedInputEvents.rawAndPreparedList()) {
      PreparedEmail email = pair.getValue();
      MimeMessage message;
      try {
        message = createMimeMessage(email);
      } catch (Exception e) {
        errorOutputs.add(new ErrorOutput(pair.getKey(), e.getMessage()));
        continue;
      }
      try {
        Transport.send(message, username, password);
        sentCount++;
        totalSize += messageSizeBytes(email);
      } catch (Exception e) {
        if (!(e instanceof MessagingException rejection) || !isAboutTheEmail(rejection)) {
          throw new DestinationFailureException(e, errorOutputs);
        }
        errorOutputs.add(new ErrorOutput(pair.getKey(), e.getMessage()));
      }
    }
    return new SimpleSinkCommand.FlushResult(sentCount, totalSize, errorOutputs);
  }

  private static boolean isAboutTheEmail(MessagingException failure) {
    if (failure instanceof AuthenticationFailedException) {
      return false;
    }
    List<Integer> replyCodes = replyCodes(failure);
    if (replyCodes.isEmpty()) {
      return failure instanceof SendFailedException;
    }
    return replyCodes.stream().allMatch(code -> code >= 500 && code != 530 && code != 535);
  }

  /** The SMTP reply codes in {@code failure} and the exceptions chained to it. */
  private static List<Integer> replyCodes(MessagingException failure) {
    List<Integer> replyCodes = new ArrayList<>();
    for (Exception current = failure;
        current != null;
        current =
            current instanceof MessagingException chained ? chained.getNextException() : null) {
      switch (current) {
        case SMTPSendFailedException sendFailure -> replyCodes.add(sendFailure.getReturnCode());
        case SMTPAddressFailedException addressFailure ->
            replyCodes.add(addressFailure.getReturnCode());
        case SMTPSenderFailedException senderFailure ->
            replyCodes.add(senderFailure.getReturnCode());
        default -> {}
      }
    }
    return replyCodes;
  }

  private SimpleSinkCommand.FlushResult flushInternal(
      SimpleSinkCommand.PreparedInputEvents<PreparedEmail> preparedInputEvents, boolean bounded)
      throws Exception {

    if (closed) {
      throw new IllegalStateException("SmtpSinkFlusher is closed");
    }

    List<PreparedEmail> emails = preparedInputEvents.preparedList();
    if (emails.isEmpty()) {
      return new SimpleSinkCommand.FlushResult(0, 0, List.of());
    }

    List<ErrorOutput> errorOutputs = new ArrayList<>();
    int sentCount = 0;
    long totalSize = 0;

    List<Pair<RecordFleakData, PreparedEmail>> rawAndPrepared =
        preparedInputEvents.rawAndPreparedList();

    for (int i = 0; i < emails.size(); i++) {
      PreparedEmail email = emails.get(i);
      RecordFleakData rawEvent = rawAndPrepared.get(i).getKey();
      try {
        MimeMessage message = createMimeMessage(email);
        Transport.send(message, username, password);
        sentCount++;
        totalSize += messageSizeBytes(email);
      } catch (Exception e) {
        if (!bounded) log.error("Failed to send email to {}", email.to(), e);
        errorOutputs.add(new ErrorOutput(rawEvent, e.getMessage()));
      }
    }

    log.debug("SMTP flush completed: {} sent, {} errors", sentCount, errorOutputs.size());
    return new SimpleSinkCommand.FlushResult(sentCount, totalSize, errorOutputs);
  }

  /**
   * Bytes of the message content we generated: subject plus body, measured as UTF-8 rather than as
   * Java chars so non-ASCII mail is not under-reported. Excludes MIME headers and transfer
   * encoding, which the mail library adds.
   */
  static long messageSizeBytes(PreparedEmail email) {
    return utf8Length(email.subject()) + utf8Length(email.body());
  }

  private static long utf8Length(String s) {
    return s == null ? 0L : s.getBytes(StandardCharsets.UTF_8).length;
  }

  MimeMessage createMimeMessage(PreparedEmail email) throws Exception {
    MimeMessage message = new MimeMessage(session);
    message.setFrom(new InternetAddress(email.from()));

    for (String to : email.to()) {
      message.addRecipient(Message.RecipientType.TO, new InternetAddress(to));
    }

    if (email.cc() != null) {
      for (String cc : email.cc()) {
        message.addRecipient(Message.RecipientType.CC, new InternetAddress(cc));
      }
    }

    message.setSubject(email.subject());
    message.setContent(email.body(), email.contentType());

    return message;
  }

  @Override
  public void close() {
    closed = true;
  }
}
