// Server-backed protection for Dates, Scan and Plan. Search and Client are
// public; the password and session token never enter localStorage or source JS.
let _pendingLockedTab = null;
const _authState = {
  authenticated: false,
  csrfToken: '',
  expiresAt: 0,
  username: '',
  accountMode: false,
  role: '',
  displayName: '',
};

function csrfToken() {
  return _authState.csrfToken;
}

function isUnlocked() {
  return Boolean(
    _authState.authenticated &&
    _authState.csrfToken &&
    Date.now() < (_authState.expiresAt * 1000)
  );
}

function _applyAuthState(data) {
  _authState.authenticated = Boolean(data?.authenticated);
  _authState.csrfToken = String(data?.csrf_token || '');
  _authState.expiresAt = Number(data?.expires_at || 0);
  _authState.username = String(data?.username || '');
  _authState.accountMode = Boolean(data?.account_mode);
  _authState.role = String(data?.role || '');
  _authState.displayName = String(data?.display_name || '');
  updateLockUi();
}

function _clearAuthState() {
  _authState.authenticated = false;
  _authState.csrfToken = '';
  _authState.expiresAt = 0;
  _authState.username = '';
  _authState.role = '';
  _authState.displayName = '';
  updateLockUi();
}

function clearSensitiveBrowserData() {
  [
    STORAGE_KEYS.scanDraft,
    STORAGE_KEYS.addDraft,
    'familiprixPlanMoveUndo',
  ].filter(Boolean).forEach(key => localStorage.removeItem(key));
  window.resetAuthenticatedAppState?.();
}

function uiIcon(name) {
  return `<svg class="icon" aria-hidden="true"><use href="/static/vendor/controls.svg#${name}"/></svg>`;
}

function updateLockUi() {
  const unlocked = isUnlocked();
  const labels = {
    search: 'Accueil',
    client: 'Trouver',
    expiry: 'Dates',
    scan: 'Scan',
    add: 'Plan',
  };
  for (const [tab, label] of Object.entries(labels)) {
    const button = document.getElementById(`tabBtn-${tab}`);
    const protectedTab = !window.AppConfig?.publicDemo && tab !== 'scan' && LOCKED_TABS.has(tab) && !unlocked;
    if (button?.dataset) {
      const symbol = {search:'store', client:'search', expiry:'calendar-days', scan:'scan-barcode', add:'map'}[tab];
      if (button.dataset.locked !== String(protectedTab)) {
        button.dataset.locked = String(protectedTab);
        button.innerHTML = uiIcon(symbol) + '<span>' + label + (protectedTab ? uiIcon('lock') : '') + '</span>';
        button.setAttribute('aria-label', label + (protectedTab ? ', accès protégé' : ''));
      }
    } else if (button) button.textContent = `${label}${protectedTab ? ' 🔒' : ''}`;
  }
  const lockButton = document.getElementById('lockButton');
  if (lockButton) {
    lockButton.hidden = !unlocked;
    lockButton.style.display = unlocked ? '' : 'none';
  }
  if (typeof updateEmployeeAccountUi === 'function') updateEmployeeAccountUi();
}

function _savedEditorName() {
  try {
    const saved = JSON.parse(localStorage.getItem(STORAGE_KEYS.editorSession) || '{}');
    return String(saved.username || '');
  } catch (_) {
    return '';
  }
}

function showLockModal(pendingTab) {
  if (window.AppConfig?.publicDemo) {
    void initializeAuth().then(ok => {
      if (ok && pendingTab) window.resumeAuthenticatedApp?.(pendingTab);
    });
    return;
  }
  if (pendingTab && LOCKED_TABS.has(pendingTab)) _pendingLockedTab = pendingTab;
  const modal = document.getElementById('lockModal');
  if (!modal) return;
  modal.style.display = 'flex';
  const error = document.getElementById('lockError');
  if (error) error.textContent = '';
  const hint = document.getElementById('personalDeviceHint');
  if (hint) hint.textContent = _authState.accountMode
    ? 'Propriétaire uniquement, sur un appareil personnel'
    : 'Sur mon appareil personnel uniquement';
  const login = document.getElementById('employeeLogin');
  const field = _authState.accountMode && !login?.value ? login : document.getElementById('lockPasswordInput');
  window.setTimeout(() => field?.focus(), 60);
}

function closeLockModal() {
  if (!isUnlocked()) return;
  dismissLockModal();
}

function dismissLockModal() {
  if (!isUnlocked()) window.cancelPendingExpiry?.();
  const modal = document.getElementById('lockModal');
  if (modal) modal.style.display = 'none';
  const input = document.getElementById('lockPasswordInput');
  if (input) input.value = '';
  const personal = document.getElementById('personalDevice');
  if (personal) personal.checked = false;
  const error = document.getElementById('lockError');
  if (error) error.textContent = '';
  _pendingLockedTab = null;
}

// A shortcut opened in an existing workspace tab may change only the fragment.
window.addEventListener?.('hashchange', () => {
  if (window.location.hash.startsWith('#owner=')) window.location.reload();
});

let _demoStart;
function initializeAuth() {
  if (!window.AppConfig?.publicDemo) return _initializeAuth();
  if (!_demoStart) {
    _demoStart = _initializeAuth().then(ok => {
      document.getElementById('demo-error').hidden = ok;
      return ok;
    }).finally(() => { _demoStart = null; });
  }
  return _demoStart;
}

async function _initializeAuth() {
  const ownerLink = /^#owner=([A-Za-z0-9_-]{43})$/.exec(window.location?.hash || '');
  if (ownerLink && !window.AppConfig?.publicDemo) {
    window.history.replaceState(null, '', window.location.pathname + window.location.search);
    try {
      const result = await secureFetch('/api/auth/owner-link', {
        method: 'POST', skipAuthHandling: true,
        headers: {'Content-Type': 'application/json'},
        body: JSON.stringify({token: ownerLink[1]}),
      });
      if (result.ok) {
        _applyAuthState(await result.json());
        return true;
      }
      if (result.status >= 500) throw new Error('unavailable');
      window.alert('Ce lien est expiré ou déjà utilisé. Si cet appareil est connecté, votre session reste ouverte.');
    } catch (_) {
      window.alert('Connexion au magasin indisponible. Rouvrez le lien original après le rétablissement du service.');
    }
  }
  try {
    const response = await secureFetch('/api/auth/status', {
      cache: 'no-store',
      skipAuthHandling: true,
    });
    const data = await response.json();
    if (typeof data.account_mode === 'boolean') _authState.accountMode = data.account_mode;
    if (!response.ok || !data.authenticated || Boolean(data.public_demo) !== Boolean(window.AppConfig?.publicDemo)) {
      _clearAuthState();
      if (!window.AppConfig?.publicDemo) clearSensitiveBrowserData();
      return false;
    }
    _applyAuthState(data);
    return true;
  } catch (_) {
    _clearAuthState();
    if (!window.AppConfig?.publicDemo) clearSensitiveBrowserData();
    return false;
  }
}

async function unlockApp() {
  const passwordInput = document.getElementById('lockPasswordInput');
  const error = document.getElementById('lockError');
  const button = document.getElementById('lockLoginButton');
  if (!passwordInput || !passwordInput.value) {
    if (error) error.textContent = 'Entrez le mot de passe.';
    passwordInput?.focus();
    return;
  }
  if (button) {
    button.disabled = true;
    button.textContent = 'Verification...';
  }
  if (error) error.textContent = '';
  try {
    const credentials = JSON.stringify({
      password: passwordInput.value,
      personal_device: document.getElementById('personalDevice')?.checked === true,
      username: _authState.accountMode ? (document.getElementById('employeeLogin')?.value || '').trim() : _savedEditorName(),
    });
    let response = null;
    let data = {};
    for (let attempt = 0; attempt < 2; attempt += 1) {
      response = await secureFetch('/api/auth/login', {
        method: 'POST',
        headers: {'Content-Type': 'application/json'},
        body: credentials,
        skipAuthHandling: true,
      });
      try { data = await response.json(); } catch (_) { data = {}; }
      const transient = response.status >= 500 || data.code === 'auth_unavailable';
      if (!transient || attempt > 0) break;
      if (button) button.textContent = 'Preparation du Plan...';
      await new Promise(resolve => window.setTimeout(resolve, 250));
    }
    passwordInput.value = '';
    if (!response.ok || !data.authenticated) {
      const unavailable = response.status >= 500 || data.code === 'auth_unavailable';
      if (error) error.textContent = unavailable
        ? 'Connexion au magasin indisponible. Réessayez dans un instant.'
        : (data.error || 'Mot de passe incorrect.');
      passwordInput.focus();
      return;
    }
    _applyAuthState(data);
    localStorage.setItem(
      STORAGE_KEYS.editorSession,
      JSON.stringify({username: data.username || 'appareil'}),
    );
    const pending = _pendingLockedTab;
    closeLockModal();
    if (document.body?.dataset?.privateStore) {
      window.location.reload();
      return;
    }
    await window.resumeAuthenticatedApp?.(pending);
  } catch (_) {
    if (error) error.textContent = 'Impossible de joindre le serveur pour le moment.';
  } finally {
    if (button) {
      button.disabled = false;
      button.textContent = 'Déverrouiller';
    }
  }
}

async function lockApp() {
  let confirmed = !isUnlocked();
  try {
    if (!confirmed) {
      const response = await secureFetch('/api/auth/logout', {method: 'POST', skipAuthHandling: true});
      confirmed = response.ok || response.status === 401;
    }
  } catch (_) {
    // Hide the protected UI even when the server cannot revoke the cookie.
  }
  _clearAuthState();
  clearSensitiveBrowserData();
  if (confirmed && document.body?.dataset?.privateStore) window.location.reload();
  if (!confirmed) {
    window.alert('Déconnexion non confirmée. Ce navigateur peut rester connecté. Une fois en ligne, rechargez la page et déconnectez-vous avant de partager cet appareil.');
  }
}

function handleAuthFailure() {
  if (window.AppConfig?.publicDemo) {
    _clearAuthState();
    void initializeAuth();
    return;
  }
  const activeTab = localStorage.getItem(STORAGE_KEYS.activeTab) || 'search';
  _clearAuthState();
  clearSensitiveBrowserData();
  if (LOCKED_TABS.has(activeTab)) {
    showLockModal(activeTab);
    const error = document.getElementById('lockError');
    if (error) error.textContent = 'Votre session a expire. Entrez le mot de passe de nouveau.';
  }
}

function enforceSessionExpiry() {
  if (_authState.authenticated && !isUnlocked()) handleAuthFailure();
}

function setAuthenticatedUsername(username) {
  _authState.username = String(username || 'appareil');
}

window.AppLock = {
  isUnlocked,
  csrfToken,
  initializeAuth,
  updateLockUi,
  showLockModal,
  closeLockModal,
  dismissLockModal,
  unlockApp,
  lockApp,
  handleAuthFailure,
  enforceSessionExpiry,
  clearSensitiveBrowserData,
  setAuthenticatedUsername,
};
