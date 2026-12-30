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
import io.fleak.zephflow.lib.commands.sink.DestinationErrors;
import io.fleak.zephflow.lib.commands.sink.DestinationFailureException;
import io.fleak.zephflow.lib.commands.sink.SimpleSinkCommand;
import jakarta.mail.AuthenticationFailedException;
import jakarta.mail.Message;
import jakarta.mail.MessagingException;
import jakarta.mail.SendFailedException;
import jakarta.mail.Session;
import jakarta.mail.Transport;
import jakarta.mail.internet.AddressException;
import jakarta.mail.internet.InternetAddress;
import jakarta.mail.internet.MimeMessage;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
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
   * throws: it cannot be reached, it refuses the login or the configured sender, or it replies with
   * a temporary 4xx code (or 530/535, which are about the login). Emails it rejects with another
   * permanent 5xx reply, such as an unknown recipient or a message too large, or with 4.5.3 (too
   * many recipients, which fails again on every retry), and emails that cannot be built, such as
   * one with an invalid address, come back as error results.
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
      if (closed) {
        throw new IllegalStateException("SmtpSinkFlusher is closed");
      }
      PreparedEmail email = pair.getValue();
      MimeMessage message;
      try {
        message = createMimeMessage(email);
      } catch (Exception e) {
        errorOutputs.add(new ErrorOutput(pair.getKey(), notBuilt(e)));
        continue;
      }
      try {
        Transport.send(message, username, password);
        sentCount++;
        totalSize += messageSizeBytes(email);
      } catch (Exception e) {
        if (!(e instanceof MessagingException rejection) || !isAboutTheEmail(rejection)) {
          throw new DestinationFailureException(destinationFailed(e), e, errorOutputs);
        }
        errorOutputs.add(new ErrorOutput(pair.getKey(), emailRejected(rejection)));
      }
    }
    return new SimpleSinkCommand.FlushResult(sentCount, totalSize, errorOutputs);
  }

  /** Why an email could not be built, without the mail library's text, which quotes addresses. */
  private static String notBuilt(Exception failure) {
    return failure instanceof AddressException
        ? "The email has an invalid address"
        : "The email could not be built";
  }

  private static String sendFailed(Exception failure) {
    return isRejectedEmail(failure)
        ? emailRejected((MessagingException) failure)
        : destinationFailed(failure);
  }

  private static boolean isRejectedEmail(Exception failure) {
    return failure instanceof MessagingException rejection && isAboutTheEmail(rejection);
  }

  private static String destinationFailed(Exception failure) {
    if (failure instanceof AuthenticationFailedException) {
      return "SMTP server refused the login";
    }
    return DestinationErrors.describe("SMTP send failed", replyCode(failure));
  }

  private static String emailRejected(MessagingException rejection) {
    return DestinationErrors.describe("SMTP server rejected the email", replyCode(rejection));
  }

  /** The first SMTP reply code in the failure's chain, such as {@code SMTP 550}, or null. */
  private static String replyCode(Exception failure) {
    if (!(failure instanceof MessagingException messagingFailure)) {
      return null;
    }
    return chain(messagingFailure).stream()
        .map(SmtpSinkFlusher::returnCode)
        .filter(Objects::nonNull)
        .findFirst()
        .map(code -> "SMTP " + code)
        .orElse(null);
  }

  private static Integer returnCode(Exception reply) {
    return switch (reply) {
      case SMTPSendFailedException sendFailure -> sendFailure.getReturnCode();
      case SMTPAddressFailedException addressFailure -> addressFailure.getReturnCode();
      case SMTPSenderFailedException senderFailure -> senderFailure.getReturnCode();
      default -> null;
    };
  }

  private static boolean isAboutTheEmail(MessagingException failure) {
    if (failure instanceof AuthenticationFailedException) {
      return false;
    }
    List<Exception> chain = chain(failure);
    if (chain.stream().anyMatch(SMTPSenderFailedException.class::isInstance)) {
      return false;
    }
    List<Exception> replies =
        chain.stream()
            .filter(
                reply ->
                    reply instanceof SMTPSendFailedException
                        || reply instanceof SMTPAddressFailedException)
            .toList();
    if (replies.isEmpty()) {
      return failure instanceof SendFailedException;
    }
    return replies.stream().allMatch(SmtpSinkFlusher::rejectsTheEmail);
  }

  private static boolean rejectsTheEmail(Exception reply) {
    int code =
        reply instanceof SMTPSendFailedException sendFailure
            ? sendFailure.getReturnCode()
            : ((SMTPAddressFailedException) reply).getReturnCode();
    if (code == 530 || code == 535) {
      return false;
    }
    return code >= 500 || (reply.getMessage() != null && reply.getMessage().contains("4.5.3"));
  }

  /** {@code failure} and the exceptions chained to it. */
  private static List<Exception> chain(MessagingException failure) {
    List<Exception> chain = new ArrayList<>();
    for (Exception current = failure;
        current != null;
        current =
            current instanceof MessagingException chained ? chained.getNextException() : null) {
      chain.add(current);
    }
    return chain;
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
      MimeMessage message;
      try {
        message = createMimeMessage(email);
      } catch (Exception e) {
        if (!bounded) log.error("Failed to build email to {}", email.to(), e);
        errorOutputs.add(new ErrorOutput(rawEvent, notBuilt(e)));
        continue;
      }
      try {
        Transport.send(message, username, password);
        sentCount++;
        totalSize += messageSizeBytes(email);
      } catch (Exception e) {
        if (!bounded) log.error("Failed to send email to {}", email.to(), e);
        errorOutputs.add(new ErrorOutput(rawEvent, sendFailed(e), !isRejectedEmail(e)));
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
