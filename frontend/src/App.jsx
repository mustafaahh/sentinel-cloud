import React, { useState, useEffect } from 'react';

const STATE_COLORS = {
  healthy: '#16a34a', // green
  suspect: '#d97706', // amber
  failed: '#dc2626',  // red
  starting: '#2563eb', // blue
};

function App() {
  const [nodes, setNodes] = useState([]);
  const [events, setEvents] = useState([]);
  const [controllerOffline, setControllerOffline] = useState(false);

  useEffect(() => {
    let isMounted = true;

    const fetchData = async () => {
      try {
        const [nodesRes, eventsRes] = await Promise.all([
          fetch('http://localhost:9000/nodes'),
          fetch('http://localhost:9000/events?limit=10'),
        ]);

        if (!nodesRes.ok || !eventsRes.ok) {
          throw new Error('Controller error response');
        }

        const nodesData = await nodesRes.json();
        const eventsData = await eventsRes.json();

        if (isMounted) {
          setNodes(nodesData);
          setEvents(eventsData);
          setControllerOffline(false);
        }
      } catch (err) {
        if (isMounted) {
          setControllerOffline(true);
        }
      }
    };

    fetchData();
    const interval = setInterval(fetchData, 1000);
    return () => {
      isMounted = false;
      clearInterval(interval);
    };
  }, []);

  const isHealthy =
    !controllerOffline &&
    nodes.length > 0 &&
    nodes.every((n) => n.state === 'healthy');

  let statusSuffix = 'Degraded';
  if (controllerOffline) {
    statusSuffix = 'Controller offline';
  } else if (isHealthy) {
    statusSuffix = 'OK';
  }

  return (
    <div
      style={{
        display: 'flex',
        flexDirection: 'column',
        alignItems: 'center',
        minHeight: '100vh',
        fontFamily: 'system-ui, -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif',
        backgroundColor: '#f8fafc',
        color: '#0f172a',
        margin: 0,
        padding: '2rem 1rem',
        boxSizing: 'border-box',
      }}
    >
      <header style={{ marginBottom: '2rem', textAlign: 'center' }}>
        <h1 style={{ fontSize: '1.75rem', fontWeight: '700', margin: 0 }}>
          Sentinel Cloud - System Status: {statusSuffix}
        </h1>
        {controllerOffline && (
          <p style={{ color: '#dc2626', marginTop: '0.5rem', fontWeight: 500 }}>
            Unable to connect to controller at http://localhost:9000
          </p>
        )}
      </header>

      <main style={{ width: '100%', maxWidth: '860px' }}>
        <section style={{ marginBottom: '2.5rem' }}>
          <h2 style={{ fontSize: '1.25rem', marginBottom: '1rem', borderBottom: '1px solid #e2e8f0', paddingBottom: '0.5rem' }}>
            Nodes
          </h2>
          <div
            style={{
              display: 'grid',
              gridTemplateColumns: 'repeat(auto-fit, minmax(220px, 1fr))',
              gap: '1rem',
            }}
          >
            {nodes.length === 0 && !controllerOffline && (
              <p style={{ color: '#64748b' }}>No nodes registered yet.</p>
            )}
            {nodes.map((node) => {
              const stateColor = STATE_COLORS[node.state] || '#64748b';
              return (
                <div
                  key={node.name}
                  style={{
                    backgroundColor: '#ffffff',
                    borderRadius: '8px',
                    padding: '1.25rem',
                    boxShadow: '0 1px 3px rgba(0,0,0,0.1)',
                    borderTop: `4px solid ${stateColor}`,
                    display: 'flex',
                    flexDirection: 'column',
                    gap: '0.5rem',
                  }}
                >
                  <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center' }}>
                    <span style={{ fontWeight: '700', fontSize: '1.1rem' }}>{node.name}</span>
                    <span
                      style={{
                        backgroundColor: stateColor,
                        color: '#ffffff',
                        fontSize: '0.75rem',
                        fontWeight: '600',
                        padding: '0.2rem 0.5rem',
                        borderRadius: '9999px',
                        textTransform: 'uppercase',
                        letterSpacing: '0.05em',
                      }}
                    >
                      {node.state}
                    </span>
                  </div>
                  <div style={{ fontSize: '0.875rem', color: '#475569' }}>
                    <strong>Zone:</strong> {node.zone}
                  </div>
                  <div style={{ fontSize: '0.875rem', color: '#475569' }}>
                    <strong>Latency:</strong> {node.last_latency_ms} ms
                  </div>
                  {node.consecutive_failures > 0 && (
                    <div style={{ fontSize: '0.875rem', color: '#dc2626' }}>
                      <strong>Missed checks:</strong> {node.consecutive_failures}
                    </div>
                  )}
                </div>
              );
            })}
          </div>
        </section>

        <section>
          <h2 style={{ fontSize: '1.25rem', marginBottom: '1rem', borderBottom: '1px solid #e2e8f0', paddingBottom: '0.5rem' }}>
            Latest Events
          </h2>
          <div
            style={{
              backgroundColor: '#ffffff',
              borderRadius: '8px',
              padding: '1rem',
              boxShadow: '0 1px 3px rgba(0,0,0,0.1)',
            }}
          >
            {events.length === 0 ? (
              <p style={{ color: '#64748b', margin: 0, fontStyle: 'italic' }}>No events recorded yet.</p>
            ) : (
              <ul style={{ listStyle: 'none', margin: 0, padding: 0 }}>
                {events.slice(0, 10).map((evt, idx) => (
                  <li
                    key={idx}
                    style={{
                      padding: '0.75rem 0',
                      borderBottom: idx < events.length - 1 ? '1px solid #f1f5f9' : 'none',
                      display: 'flex',
                      flexDirection: 'column',
                      gap: '0.25rem',
                    }}
                  >
                    <div style={{ display: 'flex', justifyContent: 'space-between', fontSize: '0.8rem', color: '#94a3b8' }}>
                      <span>{evt.time}</span>
                      <span style={{ fontWeight: '600', color: '#334155' }}>{evt.type}</span>
                    </div>
                    <div style={{ fontSize: '0.9rem', color: '#1e293b' }}>
                      <strong>{evt.node}:</strong> {evt.message}
                      {evt.detect_s !== undefined && evt.recover_s !== undefined && (
                        <span style={{ marginLeft: '0.5rem', color: '#0284c7', fontSize: '0.85rem' }}>
                          (detect: {evt.detect_s}s, recover: {evt.recover_s}s)
                        </span>
                      )}
                    </div>
                  </li>
                ))}
              </ul>
            )}
          </div>
        </section>
      </main>
    </div>
  );
}

export default App;
