import React, { useState, useEffect } from 'react';
import axios from 'axios';
import {
  LineChart,
  Line,
  XAxis,
  YAxis,
  CartesianGrid,
  Tooltip,
  ResponsiveContainer,
  BarChart,
  Bar,
  PieChart,
  Pie,
  Cell,
} from 'recharts';

const API_URL = process.env.REACT_APP_API_URL || 'http://localhost:8000';

const COLORS = ['#00d9ff', '#7c3aed', '#10b981', '#f59e0b', '#ef4444', '#ec4899'];

function App() {
  const [summary, setSummary] = useState(null);
  const [dailySales, setDailySales] = useState([]);
  const [products, setProducts] = useState([]);
  const [categories, setCategories] = useState([]);
  const [statusDist, setStatusDist] = useState([]);
  const [health, setHealth] = useState({ status: 'checking' });
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState(null);
  
  // Query state
  const [query, setQuery] = useState('');
  const [queryResult, setQueryResult] = useState(null);
  const [queryLoading, setQueryLoading] = useState(false);
  const [queryError, setQueryError] = useState(null);

  useEffect(() => {
    fetchData();
  }, []);

  const fetchData = async () => {
    setLoading(true);
    setError(null);
    
    try {
      const [healthRes, summaryRes, salesRes, productsRes, categoriesRes, statusRes] = 
        await Promise.all([
          axios.get(`${API_URL}/health`).catch(() => ({ data: { status: 'unhealthy' } })),
          axios.get(`${API_URL}/api/summary`).catch(() => ({ data: null })),
          axios.get(`${API_URL}/api/daily-sales?days=30`).catch(() => ({ data: [] })),
          axios.get(`${API_URL}/api/products?limit=10`).catch(() => ({ data: [] })),
          axios.get(`${API_URL}/api/categories`).catch(() => ({ data: [] })),
          axios.get(`${API_URL}/api/status-distribution`).catch(() => ({ data: [] })),
        ]);

      setHealth(healthRes.data);
      setSummary(summaryRes.data);
      setDailySales(salesRes.data.reverse());
      setProducts(productsRes.data);
      setCategories(categoriesRes.data);
      setStatusDist(statusRes.data);
    } catch (err) {
      setError('Failed to fetch data. Please ensure the backend is running.');
      console.error('Fetch error:', err);
    } finally {
      setLoading(false);
    }
  };

  const handleQuery = async (e) => {
    e.preventDefault();
    if (!query.trim()) return;

    setQueryLoading(true);
    setQueryError(null);
    setQueryResult(null);

    try {
      const response = await axios.post(`${API_URL}/api/query`, {
        question: query,
      });
      setQueryResult(response.data);
    } catch (err) {
      setQueryError(err.response?.data?.detail || 'Query failed. Please try again.');
    } finally {
      setQueryLoading(false);
    }
  };

  const formatCurrency = (value) => {
    return new Intl.NumberFormat('en-US', {
      style: 'currency',
      currency: 'USD',
      minimumFractionDigits: 0,
      maximumFractionDigits: 0,
    }).format(value);
  };

  const formatNumber = (value) => {
    return new Intl.NumberFormat('en-US').format(value);
  };

  if (loading) {
    return (
      <div className="app">
        <div className="loading">
          <div className="spinner"></div>
          Loading dashboard...
        </div>
      </div>
    );
  }

  return (
    <div className="app">
      <header className="header">
        <h1>🤖 Agentic BI Dashboard</h1>
        <div className="header-status">
          <span className={`status-dot ${health.status !== 'healthy' ? 'error' : ''}`}></span>
          <span>API: {health.status}</span>
          <span>| DB: {health.database}</span>
          <span>| LLM: {health.llm}</span>
        </div>
      </header>

      <main className="main-content">
        {error && (
          <div className="error-message">
            {error}
            <button onClick={fetchData} style={{ marginLeft: '1rem' }}>
              Retry
            </button>
          </div>
        )}

        {/* Summary Cards */}
        <div className="summary-grid">
          <div className="summary-card">
            <h3>Total Orders</h3>
            <div className="value">{formatNumber(summary?.total_orders || 0)}</div>
            <div className="subtitle">All time</div>
          </div>
          <div className="summary-card">
            <h3>Total Revenue</h3>
            <div className="value">{formatCurrency(summary?.total_revenue || 0)}</div>
            <div className="subtitle">All time</div>
          </div>
          <div className="summary-card">
            <h3>Avg Order Value</h3>
            <div className="value">{formatCurrency(summary?.avg_order_value || 0)}</div>
            <div className="subtitle">Per order</div>
          </div>
          <div className="summary-card">
            <h3>Unique Customers</h3>
            <div className="value">{formatNumber(summary?.unique_customers || 0)}</div>
            <div className="subtitle">Total customers</div>
          </div>
        </div>

        {/* Natural Language Query */}
        <div className="query-section">
          <h3>🔍 Ask a Question (AI-Powered)</h3>
          <form onSubmit={handleQuery} className="query-input-group">
            <input
              type="text"
              className="query-input"
              placeholder="e.g., What are the top 5 products by revenue?"
              value={query}
              onChange={(e) => setQuery(e.target.value)}
            />
            <button type="submit" className="query-button" disabled={queryLoading}>
              {queryLoading ? 'Querying...' : 'Ask'}
            </button>
          </form>
          
          {queryError && <div className="error-message">{queryError}</div>}
          
          {queryResult && (
            <div className="results-table">
              <p style={{ marginTop: '1rem', color: '#a0a0a0', fontSize: '0.875rem' }}>
                <strong>SQL:</strong> <code>{queryResult.sql_query}</code>
              </p>
              <p style={{ color: '#a0a0a0', fontSize: '0.75rem' }}>
                Execution time: {queryResult.execution_time_ms.toFixed(2)}ms
              </p>
              {queryResult.results.length > 0 ? (
                <table>
                  <thead>
                    <tr>
                      {Object.keys(queryResult.results[0]).map((key) => (
                        <th key={key}>{key}</th>
                      ))}
                    </tr>
                  </thead>
                  <tbody>
                    {queryResult.results.slice(0, 20).map((row, idx) => (
                      <tr key={idx}>
                        {Object.values(row).map((val, i) => (
                          <td key={i}>{String(val)}</td>
                        ))}
                      </tr>
                    ))}
                  </tbody>
                </table>
              ) : (
                <p>No results found.</p>
              )}
            </div>
          )}
        </div>

        {/* Charts */}
        <div className="charts-grid">
          {/* Daily Sales Chart */}
          <div className="chart-card">
            <h3>Daily Revenue (Last 30 Days)</h3>
            <ResponsiveContainer width="100%" height={250}>
              <LineChart data={dailySales}>
                <CartesianGrid strokeDasharray="3 3" stroke="#2d2d44" />
                <XAxis 
                  dataKey="date" 
                  stroke="#a0a0a0"
                  tick={{ fontSize: 10 }}
                  tickFormatter={(val) => val.slice(5)}
                />
                <YAxis 
                  stroke="#a0a0a0"
                  tick={{ fontSize: 10 }}
                  tickFormatter={(val) => `$${(val / 1000).toFixed(0)}k`}
                />
                <Tooltip 
                  contentStyle={{ 
                    background: '#1a1a2e', 
                    border: '1px solid #2d2d44',
                    borderRadius: '8px'
                  }}
                  formatter={(val) => [formatCurrency(val), 'Revenue']}
                />
                <Line 
                  type="monotone" 
                  dataKey="revenue" 
                  stroke="#00d9ff" 
                  strokeWidth={2}
                  dot={false}
                />
              </LineChart>
            </ResponsiveContainer>
          </div>

          {/* Category Distribution */}
          <div className="chart-card">
            <h3>Revenue by Category</h3>
            <ResponsiveContainer width="100%" height={250}>
              <PieChart>
                <Pie
                  data={categories.slice(0, 6)}
                  dataKey="total_revenue"
                  nameKey="category"
                  cx="50%"
                  cy="50%"
                  outerRadius={80}
                  label={({ name, percent }) => `${name} ${(percent * 100).toFixed(0)}%`}
                  labelLine={false}
                >
                  {categories.slice(0, 6).map((_, index) => (
                    <Cell key={`cell-${index}`} fill={COLORS[index % COLORS.length]} />
                  ))}
                </Pie>
                <Tooltip 
                  contentStyle={{ 
                    background: '#1a1a2e', 
                    border: '1px solid #2d2d44',
                    borderRadius: '8px'
                  }}
                  formatter={(val) => formatCurrency(val)}
                />
              </PieChart>
            </ResponsiveContainer>
          </div>

          {/* Order Status */}
          <div className="chart-card">
            <h3>Order Status Distribution</h3>
            <ResponsiveContainer width="100%" height={250}>
              <BarChart data={statusDist} layout="vertical">
                <CartesianGrid strokeDasharray="3 3" stroke="#2d2d44" />
                <XAxis type="number" stroke="#a0a0a0" tick={{ fontSize: 10 }} />
                <YAxis 
                  type="category" 
                  dataKey="status" 
                  stroke="#a0a0a0" 
                  tick={{ fontSize: 10 }}
                  width={80}
                />
                <Tooltip 
                  contentStyle={{ 
                    background: '#1a1a2e', 
                    border: '1px solid #2d2d44',
                    borderRadius: '8px'
                  }}
                />
                <Bar dataKey="count" fill="#7c3aed" radius={[0, 4, 4, 0]} />
              </BarChart>
            </ResponsiveContainer>
          </div>
        </div>

        {/* Top Products Table */}
        <div className="products-section">
          <h3>Top 10 Products by Revenue</h3>
          <div className="results-table">
            <table>
              <thead>
                <tr>
                  <th>Product</th>
                  <th>Category</th>
                  <th>Units Sold</th>
                  <th>Revenue</th>
                </tr>
              </thead>
              <tbody>
                {products.map((product, idx) => (
                  <tr key={idx}>
                    <td>{product.product_name}</td>
                    <td>{product.category}</td>
                    <td>{formatNumber(product.total_sold)}</td>
                    <td>{formatCurrency(product.revenue)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </div>
      </main>
    </div>
  );
}

export default App;
