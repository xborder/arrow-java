/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.arrow.driver.jdbc.client;

import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.arrow.flight.CallHeaders;
import org.apache.arrow.flight.CallInfo;
import org.apache.arrow.flight.CallStatus;
import org.apache.arrow.flight.FlightClientMiddleware;

/**
 * Records whether the server may hold a session for a connection, so that closing the connection
 * only sends CloseSession when there can be a session to close.
 *
 * <p>Flight SQL leaves the session mechanism to the server, typically a cookie. A session can exist
 * once the client has set session options, or once the server has sent a cookie.
 */
final class ServerSessionTracker implements FlightClientMiddleware.Factory {
  private static final String SET_COOKIE_HEADER = "Set-Cookie";

  private final AtomicBoolean sessionOptionsSet = new AtomicBoolean();
  private final AtomicBoolean cookieReceived = new AtomicBoolean();

  void onSessionOptionsSet() {
    sessionOptionsSet.set(true);
  }

  boolean isSessionOptionsSet() {
    return sessionOptionsSet.get();
  }

  boolean mayHaveSession() {
    return sessionOptionsSet.get() || cookieReceived.get();
  }

  @Override
  public FlightClientMiddleware onCallStarted(final CallInfo info) {
    return new FlightClientMiddleware() {
      @Override
      public void onBeforeSendingHeaders(final CallHeaders outgoingHeaders) {}

      @Override
      public void onHeadersReceived(final CallHeaders incomingHeaders) {
        if (incomingHeaders.containsKey(SET_COOKIE_HEADER)) {
          cookieReceived.set(true);
        }
      }

      @Override
      public void onCallCompleted(final CallStatus status) {}
    };
  }
}
