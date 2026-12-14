import { BrowserRouter, Route, Routes } from 'react-router-dom';
import { AuthProvider } from './auth/AuthProvider';
import { ProtectedRoute } from './auth/ProtectedRoute';
import { NewRunProvider } from './components/NewRunProvider';
import { Shell } from './components/Shell';
import { Login } from './pages/Login';
import { Overview } from './pages/Overview';
import { Register } from './pages/Register';
import { TaskDetail } from './pages/TaskDetail';

export default function App() {
  return (
    <BrowserRouter>
      <AuthProvider>
        <Routes>
          <Route path="/login" element={<Login />} />
          <Route path="/register" element={<Register />} />

          <Route element={<ProtectedRoute />}>
            <Route
              element={
                <NewRunProvider>
                  <Shell />
                </NewRunProvider>
              }
            >
              <Route index element={<Overview />} />
              <Route path="tasks/:id" element={<TaskDetail />} />
              <Route
                path="*"
                element={
                  <div className="page">
                    <span className="page-kicker">Not found</span>
                    <h1>That page is not on the ledger.</h1>
                    <p className="page-deck">
                      Return to the overview to inspect the current research runs.
                    </p>
                    <a className="button button--primary" href="/">
                      Back to overview
                    </a>
                  </div>
                }
              />
            </Route>
          </Route>
        </Routes>
      </AuthProvider>
    </BrowserRouter>
  );
}
