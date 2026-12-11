"""Enumerate all the capabilities in the drivers."""

from enum import Enum


class Feature(Enum):
    # === FUNCTIONAL FEATURES ===
    # Driver supports the Bookmark Manager Feature
    API_BOOKMARK_MANAGER = "Feature:API:BookmarkManager"
    # The driver offers a configuration option to limit time it spends at most,
    # trying to acquire a connection from the pool.
    # The connection acquisition timeout must account for the whole acquisition
    # execution time, whether a new connection is created, an idle connection
    # is picked up instead or we need to wait until the full pool depletes.
    API_CONNECTION_ACQUISITION_TIMEOUT = \
        "Feature:API:ConnectionAcquisitionTimeout"
    # The driver offers a method to run a query in a retryable context at the
    # driver object level.
    API_DRIVER_EXECUTE_QUERY = "Feature:API:Driver.ExecuteQuery"
    # The driver allows users to specify a session scoped auth token when
    # invoking driver.executeQuery.
    API_DRIVER_EXECUTE_QUERY_WITH_AUTH = \
        "Feature:API:Driver.ExecuteQuery:WithAuth"
    # The driver offers a method for checking if a connection to the remote
    # server of cluster can be established and retrieve the server info of the
    # reached remote.
    API_DRIVER_GET_SERVER_INFO = "Feature:API:Driver:GetServerInfo"
    # The driver offers a method for driver objects to report if they were
    # configured with a or without encryption.
    API_DRIVER_IS_ENCRYPTED = "Feature:API:Driver.IsEncrypted"
    # The driver supports setting a custom max connection lifetime
    API_DRIVER_MAX_CONNECTION_LIFETIME = \
        "Feature:API:Driver:MaxConnectionLifetime"
    # The driver supports notification filters configuration.
    API_DRIVER_NOTIFICATIONS_CONFIG = "Feature:API:Driver:NotificationsConfig"
    # The driver offers a method for checking if the provided authentication
    # information is accepted by the server.
    API_DRIVER_VERIFY_AUTHENTICATION = \
        "Feature:API:Driver.VerifyAuthentication"
    # The driver offers a method for checking if a connection to the remote
    # server of cluster can be established.
    API_DRIVER_VERIFY_CONNECTIVITY = "Feature:API:Driver.VerifyConnectivity"
    # The driver offers a method for checking if a protocol version negotiated
    # with the remote supports re-authentication.
    API_DRIVER_SUPPORTS_SESSION_AUTH = "Feature:API:Driver.SupportsSessionAuth"
    # The driver supports connection liveness check.
    API_LIVENESS_CHECK = "Feature:API:Liveness.Check"
    # The driver offers a public API for client-side property encryption:
    # encrypting and decrypting individual property values, and managing
    # encapsulated data encryption keys.
    API_PROPERTY_ENCRYPTION = "Feature:API:PropertyEncryption"
    # The driver offers a method for the result to return all records as a list
    # or array. This method should exhaust the result.
    API_RESULT_LIST = "Feature:API:Result.List"
    # The driver offers a method for the result to peek at the next record in
    # the result stream without advancing it (i.e. without consuming any
    # records)
    API_RESULT_PEEK = "Feature:API:Result.Peek"
    # The driver offers a method for the result to retrieve exactly one record.
    # This method asserts that exactly one record in left in the result
    # stream, else it will raise an exception.
    API_RESULT_SINGLE = "Feature:API:Result.Single"
    # The driver offers a method for the result to retrieve the next record in
    # the result stream. If there are no more records left in the result, the
    # driver will indicate so by returning None/null/nil/any other empty value.
    # If there are more than records, the driver emits a warning.
    # This method is supposed to always exhaust the result stream.
    API_RESULT_SINGLE_OPTIONAL = "Feature:API:Result.SingleOptional"
    # The driver offers a way to determine if exceptions are retryable or not.
    API_RETRYABLE_EXCEPTION = "Feature:API:RetryableExceptions"
    # The session configuration allows to switch the authentication context
    # by supplying new credentials. This new context is only valid for the
    # current session.
    API_SESSION_AUTH_CONFIG = "Feature:API:Session:AuthConfig"
    # The session supports notification filters configuration.
    API_SESSION_NOTIFICATIONS_CONFIG = \
        "Feature:API:Session:NotificationsConfig"
    # The driver implements configuration for client certificates.
    API_SSL_CLIENT_CERTIFICATE = "Feature:API:SSLClientCertificate"
    # The driver implements explicit configuration options for SSL.
    #  - enable / disable SSL
    #  - verify signature against system store / custom cert / not at all
    API_SSL_CONFIG = "Feature:API:SSLConfig"
    # The driver understands bolt+s, bolt+ssc, neo4j+s, and neo4j+ssc schemes
    # and will configure its ssl options automatically.
    # ...+s: enforce SSL + verify  server's signature with system's trust store
    # ...+ssc: enforce SSL but do not verify the server's signature at all
    API_SSL_SCHEMES = "Feature:API:SSLSchemes"
    # The result summary provides a way to access the transaction's
    # GqlStatusObject.
    API_SUMMARY_GQL_STATUS_OBJECTS = "Feature:API:Summary:GqlStatusObjects"
    # The profile in the summary provides a way to discern absent values for
    # fields `rows`, `dbHits`, `time`, and `pageCacheHits`.
    API_SUMMARY_PROFILE_OPTIONAL_STATS = \
        "Feature:API:Summary:Profile:OptionalStats"
    # The driver supports sending and receiving geospatial data types.
    API_TYPE_SPATIAL = "Feature:API:Type.Spatial"
    # The driver supports sending and receiving temporal data types.
    API_TYPE_TEMPORAL = "Feature:API:Type.Temporal"
    # The driver supports sending and receiving the unsupported type data type.
    API_TYPE_UNSUPPORTED_TYPE = "Feature:API:Type.UnsupportedType"
    # The driver supports sending and receiving UUID data types.
    API_TYPE_UUID = "Feature:API:Type.UUID"
    # The driver supports sending and receiving vector data types.
    API_TYPE_VECTOR = "Feature:API:Type.Vector"
    # The driver supports single-sign-on (SSO) by providing a bearer auth token
    # API.
    AUTH_BEARER = "Feature:Auth:Bearer"
    # The driver supports custom authentication by providing a dedicated auth
    # token API.
    AUTH_CUSTOM = "Feature:Auth:Custom"
    # The driver supports Kerberos authentication by providing a dedicated auth
    # token API.
    AUTH_KERBEROS = "Feature:Auth:Kerberos"
    # The driver supports an auth token manager or similar mechanism for the
    # user to provide (potentially changing) auth tokens and a way to get
    # notified when the server reports a token expired.
    AUTH_MANAGED = "Feature:Auth:Managed"
    # The driver supports Bolt protocol version 3
    BOLT_3_0 = "Feature:Bolt:3.0"
    # The driver supports Bolt protocol version 4.1
    BOLT_4_1 = "Feature:Bolt:4.1"
    # The driver supports Bolt protocol version 4.2
    BOLT_4_2 = "Feature:Bolt:4.2"
    # The driver supports Bolt protocol version 4.3
    BOLT_4_3 = "Feature:Bolt:4.3"
    # The driver supports Bolt protocol version 4.4
    BOLT_4_4 = "Feature:Bolt:4.4"
    # The driver supports Bolt protocol version 5.0
    BOLT_5_0 = "Feature:Bolt:5.0"
    # The driver supports Bolt protocol version 5.1
    BOLT_5_1 = "Feature:Bolt:5.1"
    # The driver supports Bolt protocol version 5.2
    BOLT_5_2 = "Feature:Bolt:5.2"
    # The driver supports Bolt protocol version 5.3
    BOLT_5_3 = "Feature:Bolt:5.3"
    # The driver supports Bolt protocol version 5.4
    BOLT_5_4 = "Feature:Bolt:5.4"
    # The driver supports Bolt protocol version 5.5, support dropped due
    # to a bug in the spec
    BOLT_5_5 = "Feature:Bolt:5.5"
    # The driver supports Bolt protocol version 5.6
    BOLT_5_6 = "Feature:Bolt:5.6"
    # The driver supports Bolt protocol version 5.7
    BOLT_5_7 = "Feature:Bolt:5.7"
    # The driver supports Bolt protocol version 5.8
    BOLT_5_8 = "Feature:Bolt:5.8"
    # The driver supports Bolt protocol version 6.0
    BOLT_6_0 = "Feature:Bolt:6.0"
    # The driver supports Bolt protocol version 6.1
    BOLT_6_1 = "Feature:Bolt:6.1"
    # The driver supports Bolt protocol version 6.2
    BOLT_6_2 = "Feature:Bolt:6.2"
    # The driver supports negotiating the Bolt protocol version with the server
    # using handshake manifest v1.
    BOLT_HANDSHAKE_MANIFEST_V1 = "Feature:Bolt:HandshakeManifestV1"
    # The driver supports patching DateTimes to use UTC for Bolt 4.3 and 4.4
    BOLT_PATCH_UTC = "Feature:Bolt:Patch:UTC"
    # The driver support connecting to the HTTP/Query API as initially released
    HTTP_QUERY_API_2_0 = "Feature:HTTP:QueryAPI:2.0"
    # The driver asks the HTTP/Query API for results streamed as typed JSONL
    # (`application/vnd.neo4j.query[.v1.x]+jsonl`) and hands each record to
    # the caller as it arrives, before the stream has ended
    HTTP_QUERY_API_JSONL = "Feature:HTTP:QueryAPI:JSONL"
    # The driver supports sending and receiving UUID values over the
    # HTTP/Query API (media type `application/vnd.neo4j.query.v1.2`)
    HTTP_QUERY_API_TYPE_UUID = "Feature:HTTP:QueryAPI:Type.UUID"
    # The driver retries idempotent errors on session run
    IDEMPOTENT_RETRIES = "Feature:IdempotentRetries"
    # The driver supports impersonation
    IMPERSONATION = "Feature:Impersonation"
    # The driver supports TLS 1.1 connections.
    # If this flag is missing, TestKit assumes that attempting to establish
    # such a connection fails.
    TLS_1_1 = "Feature:TLS:1.1"
    # The driver supports TLS 1.2 connections.
    # If this flag is missing, TestKit assumes that attempting to establish
    # such a connection fails.
    TLS_1_2 = "Feature:TLS:1.2"
    # The driver supports TLS 1.3 connections.
    # If this flag is missing, TestKit assumes that attempting to establish
    # such a connection fails.
    TLS_1_3 = "Feature:TLS:1.3"

    # === OPTIMIZATIONS ===
    # On receiving Neo.ClientError.Security.AuthorizationExpired, the driver
    # shouldn't reuse any open connections for anything other than finishing
    # a started job. All other connections should be re-established before
    # running the next job with them.
    OPT_AUTHORIZATION_EXPIRED_TREATMENT = "AuthorizationExpiredTreatment"
    # (Bolt 5.1+) The driver doesn't wait for a SUCCESS after HELLO but
    # pipelines a LOGIN right afterwards and consumes two messages after.
    # Likewise, doesn't wait for a SUCCESS after LOGOFF and the following
    # LOGON but pipelines it with the next message and consumes all three
    # responses at once.
    # Each saves a full round-trip.
    OPT_AUTH_PIPELINING = "Optimization:AuthPipelining"
    # The driver caches connections (e.g., in a pool) and doesn't start a new
    # one (with hand-shake, HELLO, etc.) for each query.
    OPT_CONNECTION_REUSE = "Optimization:ConnectionReuse"
    # Before handing out a pooled connection, the driver checks whether the
    # operating system already knows the connection is dead (e.g., the server
    # closed it while it sat idle in the pool) and discards it instead of
    # failing on the next use.
    OPT_DEAD_CONNECTION_DETECTION = "Optimization:DeadConnectionDetection"
    # The driver first tries to SUCCESSfully BEGIN a transaction before calling
    # the user-defined transaction function. This way, the (potentially costly)
    # transaction function is not started until a working transaction has been
    # established.
    OPT_EAGER_TX_BEGIN = "Optimization:EagerTransactionBegin"
    # For the executeQuery API, the driver doesn't wait for a SUCCESS after
    # sending BEGIN but pipelines the RUN and PULL right afterwards and
    # consumes three messages after that. This saves 2 full round-trips.
    OPT_EXECUTE_QUERY_PIPELINING = "Optimization:ExecuteQueryPipelining"
    # The driver implements a cache to match users to their most recently
    # resolved home database, routing requests with no set database to this
    # cached database if all open connections have an SSR connection hint.
    OPT_HOME_DB_CACHE = "Optimization:HomeDatabaseCache"
    # The home db cache for optimistic home db resolution treats the principal
    # in basic auth the exact same way it treats impersonated users.
    OPT_HOME_DB_CACHE_BASIC_PRINCIPAL_IS_IMP_USER = \
        "Optimization:HomeDbCacheBasicPrincipalIsImpersonatedUser"
    # Driver doesn't explicitly send message data that is the default value.
    # This conserves bandwidth.
    OPT_IMPLICIT_DEFAULT_ARGUMENTS = "Optimization:ImplicitDefaultArguments"
    # Driver should not send duplicated bookmarks to the server
    OPT_MINIMAL_BOOKMARKS_SET = "Optimization:MinimalBookmarksSet"
    # The driver sends no more than the strictly necessary RESET messages.
    OPT_MINIMAL_RESETS = "Optimization:MinimalResets"
    # The driver's VerifyAuthentication method is optimized. It
    # * reuses connections from the pool
    # * only issues a single LOGOFF/LOGON cycle
    # * doesn't issue the cycle for newly established connections
    OPT_MINIMAL_VERIFY_AUTHENTICATION = \
        "Optimization:MinimalVerifyAuthentication"
    # The driver doesn't wait for a SUCCESS after calling RUN but pipelines a
    # PULL right afterwards and consumes two messages after that. This saves a
    # full round-trip.
    OPT_PULL_PIPELINING = "Optimization:PullPipelining"
    # This feature requires `API_RESULT_LIST`.
    # The driver pulls all records (`PULL -1`) when Result.list() is called.
    # (As opposed to iterating over the Result with the configured fetch size.)
    # Note: If your driver supports this, make sure to document well that this
    #       method ignores the configures fetch size. Your users will
    #       appreciate it <3.
    OPT_RESULT_LIST_FETCH_ALL = "Optimization:ResultListFetchAll"

    # === IMPLEMENTATION DETAILS ===
    # `Driver.IsEncrypted` can also be called on closed drivers.
    DETAIL_CLOSED_DRIVER_IS_ENCRYPTED = "Detail:ClosedDriverIsEncrypted"
    # Security configuration options for encryption and certificates are
    # compared based on their value and might still match the default
    # configuration as long as values match.
    DETAIL_DEFAULT_SECURITY_CONFIG_VALUE_EQUALITY = \
        "Detail:DefaultSecurityConfigValueEquality"
    # The driver cannot differentiate between integer and float numbers.
    # I.e., JavaScript :P
    DETAIL_NUMBER_IS_NUMBER = "Detail:NumberIsNumber"

    # === CONFIGURATION HINTS (BOLT 4.3+) ===
    # The driver understands and follow the connection hint
    # connection.recv_timeout_seconds which tells it to close the connection
    # after not receiving an answer on any request for longer than the given
    # time period. On timeout, the driver should remove the server from its
    # routing table and assume all other connections to the server are dead
    # as well.
    CONF_HINT_CON_RECV_TIMEOUT = "ConfHint:connection.recv_timeout_seconds"

    # === BACKEND FEATURES FOR TESTING ===
    # The backend understands the FakeTimeInstall, FakeTimeUninstall and
    # FakeTimeTick protocol messages and provides a way to mock the system
    # time. This is mainly used for testing various timeouts.
    BACKEND_MOCK_TIME = "Backend:MockTime"
    # The backend understands the GetRoutingTable protocol message and provides
    # a way for TestKit to request the routing table (for testing only, should
    # not be exposed to the user).
    BACKEND_RT_FETCH = "Backend:RTFetch"
    # The backend understands the ForcedRoutingTableUpdate protocol message
    # and provides a way to force a routing table update (for testing only,
    # should not be exposed to the user).
    BACKEND_RT_FORCE_UPDATE = "Backend:RTForceUpdate"
