package sirannon

import (
	"context"
	"sync"
)

type topologyTransport struct {
	client        *TopologyClient
	id            string
	mutex         sync.Mutex
	closed        bool
	pool          map[string]databaseTransport
	subscriptions *topologySubscriptions
}

func newTopologyTransport(client *TopologyClient, id string) *topologyTransport {
	transport := &topologyTransport{client: client, id: id, pool: map[string]databaseTransport{}}
	transport.subscriptions = newTopologySubscriptions(transport)
	return transport
}

func (t *topologyTransport) endpoint(url string) (databaseTransport, error) {
	t.mutex.Lock()
	defer t.mutex.Unlock()
	if t.closed {
		return nil, transportClosed()
	}
	if existing := t.pool[url]; existing != nil {
		return existing, nil
	}
	var created databaseTransport
	if t.client.settings.transport == TransportHTTP {
		created = newHTTPDatabase(t.client.server(url).http, t.id)
	} else {
		created = newWSTransport(webSocketBase(url)+"/db/"+escapePathSegment(t.id), t.client.settings, t.client.lifetime)
	}
	t.pool[url] = created
	return created, nil
}

func (t *topologyTransport) requireSQL(ctx context.Context, url string) error {
	err := t.client.server(url).capabilities.requireSQL(ctx, t.client.lifetime.Done())
	if err != nil && ctx.Err() == nil {
		t.client.capabilityFailure(t.id, url, err)
	}
	return err
}

func (t *topologyTransport) readOn(ctx context.Context, url string, statement bool, read func(databaseTransport) error) error {
	if statement {
		if err := t.requireSQL(ctx, url); err != nil {
			return err
		}
	}
	transport, err := t.endpoint(url)
	if err != nil {
		return err
	}
	return read(transport)
}

func (t *topologyTransport) onRead(ctx context.Context, level ReadConcernLevel, statement bool, read func(databaseTransport) error) error {
	client := t.client
	url, err := client.readEndpoint(ctx, t.id, level)
	if err != nil {
		return err
	}
	err = t.readOn(ctx, url, statement, read)
	if err == nil || ctx.Err() != nil {
		return err
	}
	unreachable := endpointUnreachable(err)
	if client.coordinated() && shouldRefreshRouting(err) {
		if unreachable {
			client.setAside(url)
		}
		if refreshErr := client.refreshRouting(ctx, t.id); refreshErr != nil {
			return refreshErr
		}
		retryURL, routeErr := client.readEndpoint(ctx, t.id, level)
		if routeErr != nil {
			return routeErr
		}
		return t.readOn(ctx, retryURL, statement, read)
	}
	if !unreachable {
		return err
	}
	writeURL, writeErr := client.writeEndpoint(ctx, t.id)
	if writeErr != nil || url == writeURL {
		return err
	}
	client.setAside(url)
	fallbackURL, routeErr := client.readEndpoint(ctx, t.id, level)
	if routeErr != nil {
		return routeErr
	}
	return t.readOn(ctx, fallbackURL, statement, read)
}

func (t *topologyTransport) onWrite(ctx context.Context, statement bool, write func(databaseTransport) error) error {
	url, err := t.client.writeEndpoint(ctx, t.id)
	if err != nil {
		return err
	}
	if statement {
		if err := t.requireSQL(ctx, url); err != nil {
			return err
		}
	}
	transport, err := t.endpoint(url)
	if err != nil {
		return err
	}
	err = write(transport)
	if err != nil && ctx.Err() == nil && t.client.coordinated() && shouldRefreshRouting(err) {
		if endpointUnreachable(err) {
			t.client.setAside(url)
		}
		_ = t.client.refreshRouting(ctx, t.id)
	}
	return err
}

const perQueryReadConcernRefused = "The topology-aware client applies TopologyOptions.ReadConcern to every read; pass no WithReadConcern per query"

func (t *topologyTransport) query(ctx context.Context, call statementCall) ([]Row, error) {
	if call.readConcern != nil {
		return nil, newError(CodeInvalidArgument, perQueryReadConcernRefused)
	}
	var rows []Row
	err := t.onRead(ctx, "", call.name == "", func(transport databaseTransport) error {
		var err error
		rows, err = transport.query(ctx, call)
		return err
	})
	return rows, err
}

func (t *topologyTransport) queryColumns(ctx context.Context, call columnsCall) (QueryColumnsResponse, error) {
	if call.readConcern != nil {
		return QueryColumnsResponse{}, newError(CodeInvalidArgument, perQueryReadConcernRefused)
	}
	var answer QueryColumnsResponse
	err := t.onRead(ctx, "", true, func(transport databaseTransport) error {
		var err error
		answer, err = transport.queryColumns(ctx, call)
		return err
	})
	return answer, err
}

func (t *topologyTransport) execute(ctx context.Context, call statementCall) ([]ExecuteResult, error) {
	var results []ExecuteResult
	err := t.onWrite(ctx, call.name == "", func(transport databaseTransport) error {
		var err error
		results, err = transport.execute(ctx, call)
		return err
	})
	return results, err
}

func (t *topologyTransport) transaction(ctx context.Context, statements []Statement, concern *WriteConcern) ([]ExecuteResult, error) {
	var results []ExecuteResult
	err := t.onWrite(ctx, true, func(transport databaseTransport) error {
		var err error
		results, err = transport.transaction(ctx, statements, concern)
		return err
	})
	return results, err
}

func (t *topologyTransport) batch(ctx context.Context, sql string, paramsBatch []any, concern *WriteConcern) ([]ExecuteResult, error) {
	var results []ExecuteResult
	err := t.onWrite(ctx, true, func(transport databaseTransport) error {
		var err error
		results, err = transport.batch(ctx, sql, paramsBatch, concern)
		return err
	})
	return results, err
}

func (t *topologyTransport) load(ctx context.Context, sql string, paramsBatch []any, options LoadOptions) (LoadResult, error) {
	var result LoadResult
	err := t.onWrite(ctx, true, func(transport databaseTransport) error {
		var err error
		result, err = transport.load(ctx, sql, paramsBatch, options)
		return err
	})
	return result, err
}

func (t *topologyTransport) ack(ctx context.Context, deviceID string, seq int64) (*AckResponse, error) {
	var answer *AckResponse
	err := t.onWrite(ctx, false, func(transport databaseTransport) error {
		var err error
		answer, err = transport.ack(ctx, deviceID, seq)
		return err
	})
	return answer, err
}

func (t *topologyTransport) subscribe(ctx context.Context, spec subscriptionSpec) (closer, error) {
	open := func(ctx context.Context, transport databaseTransport, _ string) (closer, error) {
		return transport.subscribe(ctx, spec)
	}
	return t.subscriptions.track(ctx, open)
}

func (t *topologyTransport) live(ctx context.Context, spec liveSpec) (closer, error) {
	open := func(ctx context.Context, transport databaseTransport, url string) (closer, error) {
		routed := spec
		routed.digest = func(ctx context.Context, refresh bool) (string, error) {
			return t.client.server(url).capabilities.registryDigest(ctx, refresh, t.client.lifetime.Done())
		}
		return transport.live(ctx, routed)
	}
	return t.subscriptions.track(ctx, open)
}

func (t *topologyTransport) close() {
	t.mutex.Lock()
	if t.closed {
		t.mutex.Unlock()
		return
	}
	t.closed = true
	pool := t.pool
	t.pool = map[string]databaseTransport{}
	t.subscriptions.forgetLocked()
	t.mutex.Unlock()
	for _, transport := range pool {
		transport.close()
	}
}

// Database returns a [RemoteDatabase] whose calls the client routes across the replication group.
// Later calls with the same identifier return the same value until you close it. Reads through it fail with INVALID_ARGUMENT when you pass [WithReadConcern], because
// [TopologyOptions.ReadConcern] applies to every read. Database fails with INVALID_ARGUMENT for an
// empty identifier and with TRANSPORT_ERROR once the client is closed.
func (c *TopologyClient) Database(id string) (*RemoteDatabase, error) {
	if id == "" {
		return nil, invalidArgument("A database needs an identifier")
	}
	c.mutex.Lock()
	defer c.mutex.Unlock()
	if c.closed {
		return nil, transportClosed()
	}
	if existing := c.databases[id]; existing != nil {
		return existing, nil
	}
	transport := newTopologyTransport(c, id)
	var database *RemoteDatabase
	database = newRemoteDatabase(c.lifetime, id, transport, nil, func() {
		c.mutex.Lock()
		if c.databases[id] == database {
			delete(c.databases, id)
			delete(c.transports, id)
		}
		c.mutex.Unlock()
	})
	c.databases[id] = database
	c.transports[id] = transport
	return database, nil
}

// Close closes every database that the client opened and waits for the client's background
// goroutines to finish. It then closes the idle connections of the http.Client that NewTopology
// created. A second call to Close returns at once.
func (c *TopologyClient) Close() {
	c.mutex.Lock()
	if c.closed {
		c.mutex.Unlock()
		return
	}
	c.closed = true
	open := make([]*RemoteDatabase, 0, len(c.databases))
	for _, database := range c.databases {
		open = append(open, database)
	}
	c.databases = map[string]*RemoteDatabase{}
	c.transports = map[string]*topologyTransport{}
	c.mutex.Unlock()
	for _, database := range open {
		database.Close()
	}
	c.cancel()
	c.tasks.closeAndWait()
	if c.settings.ownsHTTPClient {
		c.settings.httpClient.CloseIdleConnections()
	}
}
