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

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.net.URI;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import org.apache.arrow.flight.CallHeaders;
import org.apache.arrow.flight.CallInfo;
import org.apache.arrow.flight.CallOption;
import org.apache.arrow.flight.CallStatus;
import org.apache.arrow.flight.CloseSessionRequest;
import org.apache.arrow.flight.FlightCallHeaders;
import org.apache.arrow.flight.FlightDescriptor;
import org.apache.arrow.flight.FlightEndpoint;
import org.apache.arrow.flight.FlightInfo;
import org.apache.arrow.flight.FlightMethod;
import org.apache.arrow.flight.FlightStatusCode;
import org.apache.arrow.flight.FlightStream;
import org.apache.arrow.flight.Location;
import org.apache.arrow.flight.SetSessionOptionsRequest;
import org.apache.arrow.flight.SetSessionOptionsResult;
import org.apache.arrow.flight.Ticket;
import org.apache.arrow.flight.sql.FlightSqlClient;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.util.AutoCloseables;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

public class ArrowFlightSqlClientHandlerTest {

  @Test
  public void testGetStreamsRejectsUnencryptedEndpointOnEncryptedConnection() throws Exception {
    try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE)) {
      final FlightSqlClient sqlClient = mock(FlightSqlClient.class);
      try (ArrowFlightSqlClientHandler handler = encryptedHandler(sqlClient, allocator)) {
        // A server-supplied location that asks the driver to drop back to plaintext.
        final FlightInfo flightInfo =
            flightInfoWithLocations(Location.forGrpcInsecure("other.example.com", 443));

        // A connection attempt would fail with a different error, so the message shows that the
        // location was refused before connecting and sending the credentials.
        final SQLException ex =
            assertThrows(SQLException.class, () -> handler.getStreams(flightInfo));
        assertTrue(ex.getMessage().contains("without encryption"), ex.getMessage());
        // The stream is not fetched over the original connection instead.
        verifyNoInteractions(sqlClient);
      }
    }
  }

  @Test
  public void testGetStreamsFallsBackToNextLocationAfterUnencryptedEndpoint() throws Exception {
    try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE)) {
      final FlightSqlClient sqlClient = mock(FlightSqlClient.class);
      final FlightStream stream = mock(FlightStream.class);
      when(sqlClient.getStream(any(Ticket.class), any(CallOption[].class))).thenReturn(stream);
      try (ArrowFlightSqlClientHandler handler = encryptedHandler(sqlClient, allocator)) {
        final FlightInfo flightInfo =
            flightInfoWithLocations(
                Location.forGrpcInsecure("other.example.com", 443), Location.reuseConnection());

        final List<CloseableEndpointStreamPair> streams = handler.getStreams(flightInfo);
        assertEquals(1, streams.size());
        assertSame(stream, streams.get(0).getStream());
        AutoCloseables.close(streams);
      }
    }
  }

  @ParameterizedTest
  @MethodSource
  public void testGetStreamsRefusesOtherLocationsWhenNotFollowingEndpointLocations(
      final boolean useEncryption, final Location location) throws Exception {
    try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE)) {
      final FlightSqlClient sqlClient = mock(FlightSqlClient.class);
      try (ArrowFlightSqlClientHandler handler =
          handler(
              sqlClient,
              builder(allocator)
                  .withEncryption(useEncryption)
                  .withFollowEndpointLocations(false))) {
        final FlightInfo flightInfo = flightInfoWithLocations(location);

        // A connection attempt would fail with a different error, so the message shows that the
        // location was refused before connecting and sending the credentials.
        final SQLException ex =
            assertThrows(SQLException.class, () -> handler.getStreams(flightInfo));
        assertTrue(ex.getMessage().contains("followEndpointLocations"), ex.getMessage());
        verifyNoInteractions(sqlClient);
      }
    }
  }

  private static Object[] testGetStreamsRefusesOtherLocationsWhenNotFollowingEndpointLocations() {
    return new Object[] {
      new Object[] {true, Location.forGrpcTls("other.example.com", 443)},
      new Object[] {true, Location.forGrpcTls("localhost", 8443)},
      new Object[] {false, Location.forGrpcInsecure("other.example.com", 443)},
      // On the connection's host and port, but needing another transport.
      new Object[] {false, Location.forGrpcTls("localhost", 443)},
      new Object[] {true, new Location(URI.create("https://localhost:443/results"))},
    };
  }

  @Test
  public void testGetStreamsKeepsFollowEndpointLocationsSettingAfterBuilderChanges()
      throws Exception {
    try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE)) {
      final FlightSqlClient sqlClient = mock(FlightSqlClient.class);
      final ArrowFlightSqlClientHandler.Builder builder =
          builder(allocator).withFollowEndpointLocations(false);
      try (ArrowFlightSqlClientHandler handler = handler(sqlClient, builder)) {
        builder.withFollowEndpointLocations(true);
        final FlightInfo flightInfo =
            flightInfoWithLocations(Location.forGrpcInsecure("other.example.com", 443));

        final SQLException ex =
            assertThrows(SQLException.class, () -> handler.getStreams(flightInfo));
        assertTrue(ex.getMessage().contains("followEndpointLocations is false"), ex.getMessage());
        verifyNoInteractions(sqlClient);
      }
    }
  }

  @Test
  public void testGetStreamsOmitsUriDetailsWhenNotFollowingEndpointLocations() throws Exception {
    try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE)) {
      final FlightSqlClient sqlClient = mock(FlightSqlClient.class);
      try (ArrowFlightSqlClientHandler handler =
          handler(sqlClient, builder(allocator).withFollowEndpointLocations(false))) {
        final FlightInfo flightInfo =
            flightInfoWithLocations(
                new Location(
                    URI.create("https://userinfo@other.example.com:443/results?query#fragment")));

        final SQLException ex =
            assertThrows(SQLException.class, () -> handler.getStreams(flightInfo));
        final String message = ex.getMessage();
        assertTrue(message.contains("scheme=https, host=other.example.com, port=443"), message);
        assertFalse(message.contains("userinfo"), message);
        assertFalse(message.contains("/results"), message);
        assertFalse(message.contains("?query"), message);
        assertFalse(message.contains("#fragment"), message);
        verifyNoInteractions(sqlClient);
      }
    }
  }

  @ParameterizedTest
  @MethodSource
  public void testGetStreamsUsesConnectionWhenNotFollowingEndpointLocations(
      final List<Location> locations) throws Exception {
    try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE)) {
      final FlightSqlClient sqlClient = mock(FlightSqlClient.class);
      final FlightStream stream = mock(FlightStream.class);
      when(sqlClient.getStream(any(Ticket.class), any(CallOption[].class))).thenReturn(stream);
      try (ArrowFlightSqlClientHandler handler =
          handler(
              sqlClient,
              builder(allocator)
                  .withHostnameOverride("flight.example.com")
                  .withFollowEndpointLocations(false))) {
        final FlightInfo flightInfo = flightInfoWithLocations(locations.toArray(new Location[0]));

        final List<CloseableEndpointStreamPair> streams = handler.getStreams(flightInfo);
        assertEquals(1, streams.size());
        assertSame(stream, streams.get(0).getStream());
        AutoCloseables.close(streams);
      }
    }
  }

  private static Object[] testGetStreamsUsesConnectionWhenNotFollowingEndpointLocations() {
    return new Object[] {
      Collections.singletonList(Location.forGrpcTls("localhost", 443)),
      // Fetched over the encrypted connection, so this does not drop TLS.
      Collections.singletonList(Location.forGrpcInsecure("localhost", 443)),
      Collections.singletonList(new Location(URI.create("grpc://localhost:443"))),
      Collections.singletonList(Location.forGrpcTls("flight.example.com", 443)),
      // Schemes are case-insensitive.
      Collections.singletonList(new Location(URI.create("GRPC+TLS://localhost:443"))),
      Collections.singletonList(new Location(URI.create("ARROW-FLIGHT-REUSE-CONNECTION://?"))),
      // The other location is skipped instead of failing the query.
      Arrays.asList(Location.forGrpcTls("other.example.com", 443), Location.reuseConnection()),
    };
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void testGetStreamsSkipsLocationWithoutScheme(final boolean followEndpointLocations)
      throws Exception {
    try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE)) {
      final FlightSqlClient sqlClient = mock(FlightSqlClient.class);
      final FlightStream stream = mock(FlightStream.class);
      when(sqlClient.getStream(any(Ticket.class), any(CallOption[].class))).thenReturn(stream);
      try (ArrowFlightSqlClientHandler handler =
          handler(
              sqlClient, builder(allocator).withFollowEndpointLocations(followEndpointLocations))) {
        final FlightInfo flightInfo =
            flightInfoWithLocations(
                new Location(URI.create("//localhost:443")), Location.reuseConnection());

        final List<CloseableEndpointStreamPair> streams = handler.getStreams(flightInfo);
        assertEquals(1, streams.size());
        assertSame(stream, streams.get(0).getStream());
        AutoCloseables.close(streams);
      }
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void testGetStreamsRefusesLocationWithoutScheme(final boolean followEndpointLocations)
      throws Exception {
    try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE)) {
      final FlightSqlClient sqlClient = mock(FlightSqlClient.class);
      try (ArrowFlightSqlClientHandler handler =
          handler(
              sqlClient, builder(allocator).withFollowEndpointLocations(followEndpointLocations))) {
        final FlightInfo flightInfo =
            flightInfoWithLocations(new Location(URI.create("//localhost:443")));

        final SQLException ex =
            assertThrows(SQLException.class, () -> handler.getStreams(flightInfo));
        assertTrue(ex.getMessage().contains("without a scheme"), ex.getMessage());
        verifyNoInteractions(sqlClient);
      }
    }
  }

  private static ArrowFlightSqlClientHandler.Builder builder(final BufferAllocator allocator) {
    return new ArrowFlightSqlClientHandler.Builder()
        .withHost("localhost")
        .withPort(443)
        .withEncryption(true)
        .withUsername("user")
        .withPassword("password")
        .withBufferAllocator(allocator);
  }

  private static ArrowFlightSqlClientHandler encryptedHandler(
      final FlightSqlClient sqlClient, final BufferAllocator allocator) {
    return handler(sqlClient, builder(allocator));
  }

  private static ArrowFlightSqlClientHandler handler(
      final FlightSqlClient sqlClient, final ArrowFlightSqlClientHandler.Builder builder) {
    return handler(sqlClient, builder, new ServerSessionTracker());
  }

  private static ArrowFlightSqlClientHandler handler(
      final FlightSqlClient sqlClient,
      final ArrowFlightSqlClientHandler.Builder builder,
      final ServerSessionTracker sessionTracker) {
    return new ArrowFlightSqlClientHandler(
        "cacheKey", sqlClient, builder, new ArrayList<>(), Optional.empty(), null, sessionTracker);
  }

  private static ServerSessionTracker trackerWithSessionOptions() {
    final ServerSessionTracker sessionTracker = new ServerSessionTracker();
    sessionTracker.onSessionOptionsSet();
    return sessionTracker;
  }

  private static FlightInfo flightInfoWithLocations(final Location... locations) {
    return new FlightInfo(
        new Schema(Collections.emptyList()),
        FlightDescriptor.command(new byte[0]),
        Collections.singletonList(new FlightEndpoint(new Ticket(new byte[0]), locations)),
        -1,
        -1);
  }

  @ParameterizedTest
  @MethodSource
  public void testCloseHandlesFlightRuntimeException(CallStatus callStatus, boolean shouldSuppress)
      throws Exception {
    FlightSqlClient sqlClient = mock(FlightSqlClient.class);
    doThrow(callStatus.toRuntimeException()).when(sqlClient).close();
    ArrowFlightSqlClientHandler sqlClientHandler =
        handler(sqlClient, new ArrowFlightSqlClientHandler.Builder(), trackerWithSessionOptions());

    if (shouldSuppress) {
      assertDoesNotThrow(sqlClientHandler::close);
    } else {
      assertThrows(SQLException.class, sqlClientHandler::close);
    }
    verify(sqlClient).close();
  }

  private static Object[] testCloseHandlesFlightRuntimeException() {
    return new Object[] {
      new Object[] {
        new CallStatus(FlightStatusCode.INTERNAL, null, "Connection closed after GOAWAY", null),
        true
      },
      new Object[] {
        new CallStatus(FlightStatusCode.INTERNAL, null, "Not a benign internal error", null), false
      },
      new Object[] {new CallStatus(FlightStatusCode.UNAVAILABLE, null, null, null), true},
      new Object[] {new CallStatus(FlightStatusCode.UNKNOWN, null, null, null), false},
    };
  }

  @ParameterizedTest
  @EnumSource(
      value = FlightStatusCode.class,
      names = {"OK"},
      mode = EnumSource.Mode.EXCLUDE)
  public void testCloseSessionFailureDoesNotFailClose(FlightStatusCode code) throws Exception {
    FlightSqlClient sqlClient = mock(FlightSqlClient.class);
    doThrow(new CallStatus(code, null, null, null).toRuntimeException())
        .when(sqlClient)
        .closeSession(any(CloseSessionRequest.class), any(CallOption[].class));
    ArrowFlightSqlClientHandler sqlClientHandler =
        handler(sqlClient, new ArrowFlightSqlClientHandler.Builder(), trackerWithSessionOptions());

    assertDoesNotThrow(sqlClientHandler::close);
    verify(sqlClient)
        .closeSession(
            any(CloseSessionRequest.class), eq(ArrowFlightSqlClientHandler.CLOSE_SESSION_TIMEOUT));
    verify(sqlClient).close();
  }

  @Test
  public void testCloseWithoutSessionDoesNotCloseSession() throws Exception {
    FlightSqlClient sqlClient = mock(FlightSqlClient.class);
    ArrowFlightSqlClientHandler sqlClientHandler =
        handler(sqlClient, new ArrowFlightSqlClientHandler.Builder());

    sqlClientHandler.close();

    verify(sqlClient, never())
        .closeSession(any(CloseSessionRequest.class), any(CallOption[].class));
    verify(sqlClient).close();
  }

  @Test
  public void testCloseAfterSetCatalogClosesSession() throws Exception {
    FlightSqlClient sqlClient = mock(FlightSqlClient.class);
    when(sqlClient.setSessionOptions(any(SetSessionOptionsRequest.class), any(CallOption[].class)))
        .thenReturn(new SetSessionOptionsResult(Collections.emptyMap()));
    ArrowFlightSqlClientHandler sqlClientHandler =
        handler(sqlClient, new ArrowFlightSqlClientHandler.Builder());

    sqlClientHandler.setCatalog("test_catalog");
    sqlClientHandler.close();

    verify(sqlClient).closeSession(any(CloseSessionRequest.class), any(CallOption[].class));
    verify(sqlClient).close();
  }

  @Test
  public void testCloseAfterSessionCookieClosesSession() throws Exception {
    FlightSqlClient sqlClient = mock(FlightSqlClient.class);
    ServerSessionTracker sessionTracker = new ServerSessionTracker();
    CallHeaders headers = new FlightCallHeaders();
    headers.insert("Set-Cookie", "session=1");
    sessionTracker.onCallStarted(new CallInfo(FlightMethod.HANDSHAKE)).onHeadersReceived(headers);
    ArrowFlightSqlClientHandler sqlClientHandler =
        handler(sqlClient, new ArrowFlightSqlClientHandler.Builder(), sessionTracker);

    sqlClientHandler.close();

    verify(sqlClient).closeSession(any(CloseSessionRequest.class), any(CallOption[].class));
    verify(sqlClient).close();
  }

  @Test
  public void testHeadersWithoutCookieDoNotStartSession() {
    ServerSessionTracker sessionTracker = new ServerSessionTracker();
    CallHeaders headers = new FlightCallHeaders();
    headers.insert("x-other", "value");
    sessionTracker.onCallStarted(new CallInfo(FlightMethod.HANDSHAKE)).onHeadersReceived(headers);

    assertFalse(sessionTracker.mayHaveSession());
  }

  @Test
  public void testCloseFromBuilderCopyDoesNotCloseSession() throws Exception {
    FlightSqlClient sqlClient = mock(FlightSqlClient.class);
    ArrowFlightSqlClientHandler sqlClientHandler =
        handler(
            sqlClient,
            new ArrowFlightSqlClientHandler.Builder(new ArrowFlightSqlClientHandler.Builder()),
            trackerWithSessionOptions());

    sqlClientHandler.close();

    verify(sqlClient, never())
        .closeSession(any(CloseSessionRequest.class), any(CallOption[].class));
    verify(sqlClient).close();
  }
}
