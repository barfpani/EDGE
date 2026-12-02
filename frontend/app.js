const API_BASE = "http://localhost:8080";

let selectedMachine = null;
let authToken = localStorage.getItem("edge_google_id_token") || null;
let currentUser = null;

// Read configured Client ID from localStorage, window global, or prompt/fallback
const GOOGLE_CLIENT_ID =
  localStorage.getItem("edge_google_client_id") ||
  window.EDGE_GOOGLE_CLIENT_ID ||
  "";

function qs(selector) {
  return document.querySelector(selector);
}

function logTo(containerSelector, message, data = null) {
  const box = qs(containerSelector);
  const item = document.createElement("div");
  item.className = "log-item";
  item.textContent = data
    ? `${message}\n${JSON.stringify(data, null, 2)}`
    : message;
  box.prepend(item);
}

function statusText(value) {
  switch (Number(value)) {
    case 0: return "RUNNING";
    case 1: return "IDLE";
    case 2: return "BREAKDOWN";
    case 3: return "SUSPENSION";
    default: return `UNKNOWN(${value})`;
  }
}

function escapeHtml(value) {
  return String(value)
    .replaceAll("&", "&amp;")
    .replaceAll("<", "&lt;")
    .replaceAll(">", "&gt;")
    .replaceAll('"', "&quot;")
    .replaceAll("'", "&#039;");
}

async function api(path, options = {}) {
  const headers = {
    "Content-Type": "application/json",
    ...(options.headers || {}),
  };

  // Automatically attach Google ID token if available
  if (authToken) {
    headers["Authorization"] = `Bearer ${authToken}`;
  }

  const res = await fetch(`${API_BASE}${path}`, {
    ...options,
    headers,
  });

  let data = null;
  try {
    data = await res.json();
  } catch (_) {}

  if (!res.ok) {
    if (res.status === 401 || res.status === 403) {
      if (res.status === 401 && authToken) {
        logTo("#updates_body", "Authentication session expired or invalid.");
      }
    }
    throw new Error(data?.error || `HTTP ${res.status}`);
  }

  return data;
}

async function pingServer() {
  try {
    await api("/ping");
    qs("#status_server").textContent = "SERVER - ONLINE";
  } catch (err) {
    qs("#status_server").textContent = "SERVER - OFFLINE";
    logTo("#response_body", `Ping failed: ${err.message}`);
  }
}

async function loadMachines() {
  try {
    const data = await api("/machines");
    const tbody = qs("#machines_table tbody");
    tbody.innerHTML = "";

    data.forEach((machine) => {
      const tr = document.createElement("tr");
      if (selectedMachine === machine.serial) {
        tr.classList.add("selected");
      }

      tr.innerHTML = `
        <td>${escapeHtml(machine.serial)}</td>
        <td>${escapeHtml(statusText(machine.status))}</td>
      `;

      tr.addEventListener("click", async () => {
        selectedMachine = machine.serial;
        qs("#status_selected").textContent = `SELECTED - ${machine.serial}`;
        await loadMachineDetails(machine.serial);
        await loadMachines();
      });

      tbody.appendChild(tr);
    });
  } catch (err) {
    logTo("#updates_body", `Machine load failed: ${err.message}`);
  }
}

async function loadMachineDetails(machineId) {
  try {
    const data = await api(`/machines/${machineId}`);
    const detailBox = qs("#machine_detail_box");

    detailBox.innerHTML = `
      <div class="detail-row"><strong>Machine ID:</strong> ${escapeHtml(data.machine_id)}</div>
      <div class="detail-row"><strong>Machine Serial:</strong> ${escapeHtml(data.machine_serial)}</div>
      <div class="detail-row"><strong>Name:</strong> ${escapeHtml(data.machine_name)}</div>
      <div class="detail-row"><strong>Controller:</strong> ${escapeHtml(data.controller_serial)}</div>
      <div class="detail-row"><strong>Status:</strong> ${escapeHtml(statusText(data.status))}</div>
      <div class="detail-row"><strong>Production Count:</strong> ${escapeHtml(data.production_count)}</div>
      <div class="detail-row"><strong>Cycle Time:</strong> ${escapeHtml(data.cycle_time_ms)}</div>
      <div class="detail-row"><strong>Product ID:</strong> ${escapeHtml(data.product_id ?? "null")}</div>
      <div class="detail-row"><strong>Operation ID:</strong> ${escapeHtml(data.operation_id ?? "null")}</div>
      <div class="detail-row"><strong>Operator ID:</strong> ${escapeHtml(data.operator_id ?? "null")}</div>
    `;
  } catch (err) {
    logTo("#updates_body", `Machine detail failed: ${err.message}`);
  }
}

async function loadMqttFeed() {
  try {
    const data = await api("/mqtt/messages");
    const box = qs("#mqtt_feed");
    box.innerHTML = "";

    [...data].reverse().forEach((msg) => {
      const item = document.createElement("div");
      item.className = "mqtt-item";
      item.innerHTML = `
        <div class="mqtt-topic">${escapeHtml(msg.kind)} | ${escapeHtml(msg.machine_serial || "-")} | ${escapeHtml(msg.topic)}</div>
        <div class="mqtt-payload">${escapeHtml(msg.payload)}</div>
      `;
      box.appendChild(item);
    });
  } catch (err) {
    logTo("#updates_body", `MQTT feed failed: ${err.message}`);
  }
}

function activeMachineOrThrow(inputId) {
  const value = qs(inputId).value.trim();
  if (!value) {
    throw new Error("Machine serial is required");
  }
  return value;
}

function positiveIntegerFromInputOrThrow(inputId, fieldLabel) {
  const rawValue = qs(inputId).value.trim();
  const parsed = Number(rawValue);
  if (!Number.isInteger(parsed) || parsed < 1) {
    throw new Error(`${fieldLabel} must be a positive integer`);
  }
  return parsed;
}

async function submitJson(path, payload) {
  const data = await api(path, {
    method: "POST",
    body: JSON.stringify(payload),
  });
  logTo("#response_body", "Request success", data);
  await loadMachines();
  await loadMqttFeed();
}

async function submitPut(path, payload) {
  const data = await api(path, {
    method: "PUT",
    body: JSON.stringify(payload),
  });
  logTo("#response_body", "Request success", data);
  await loadMachines();
  await loadMqttFeed();
}

function wireAccordions() {
  document.querySelectorAll(".accordion").forEach((button) => {
    button.addEventListener("click", () => {
      button.classList.toggle("active");
      const panel = button.nextElementSibling;
      panel.style.maxHeight = panel.style.maxHeight
        ? null
        : `${panel.scrollHeight}px`;
    });
  });
}

function wireTabs() {
  const obsTabs = document.querySelectorAll("#tabs_observation .tab");
  const views = {
    machines: qs("#view_machines"),
    mqtt: qs("#view_mqtt"),
    machine_detail: qs("#view_machine_detail"),
    users: qs("#view_users"),
  };

  obsTabs.forEach((tab) => {
    tab.addEventListener("click", () => {
      obsTabs.forEach((t) => t.classList.remove("selected"));
      tab.classList.add("selected");

      Object.values(views).forEach((view) => view && view.classList.remove("active"));
      if (views[tab.dataset.view]) {
        views[tab.dataset.view].classList.add("active");
        if (tab.dataset.view === "users") {
          loadUsersList();
        }
      }
    });
  });
}

function wireForms() {
  qs("#form_change_product").addEventListener("submit", async (e) => {
    e.preventDefault();
    try {
      const machine = activeMachineOrThrow("#product_machine_id");
      const newProductId = positiveIntegerFromInputOrThrow("#new_product_id", "Product ID");
      await submitPut(`/machines/${machine}/product`, { new_product_id: newProductId });
    } catch (err) {
      logTo("#response_body", `Product change failed: ${err.message}`);
    }
  });

  qs("#form_change_operation").addEventListener("submit", async (e) => {
    e.preventDefault();
    try {
      const machine = activeMachineOrThrow("#operation_machine_id");
      const newOperationId = positiveIntegerFromInputOrThrow("#new_operation_id", "Operation ID");
      await submitPut(`/machines/${machine}/operation`, { new_operation_id: newOperationId });
    } catch (err) {
      logTo("#response_body", `Operation change failed: ${err.message}`);
    }
  });

  qs("#form_change_operator").addEventListener("submit", async (e) => {
    e.preventDefault();
    try {
      const machine = activeMachineOrThrow("#operator_machine_id");
      const newOperatorId = positiveIntegerFromInputOrThrow("#new_operator_id", "Operator ID");
      await submitPut(`/machines/${machine}/operator`, { new_operator_id: newOperatorId });
    } catch (err) {
      logTo("#response_body", `Operator change failed: ${err.message}`);
    }
  });

  qs("#form_suspend_machine").addEventListener("submit", async (e) => {
    e.preventDefault();
    try {
      const machine = activeMachineOrThrow("#suspend_machine_id");
      await submitJson(`/machines/${machine}/suspend`, {
        operator_id: positiveIntegerFromInputOrThrow("#suspend_operator_id", "Operator ID"),
        reason: qs("#suspend_reason").value.trim(),
      });
    } catch (err) {
      logTo("#response_body", `Suspend failed: ${err.message}`);
    }
  });

  qs("#form_pull_suspension").addEventListener("submit", async (e) => {
    e.preventDefault();
    try {
      const machine = activeMachineOrThrow("#pull_susp_machine_id");
      await submitJson(`/machines/${machine}/pull_suspension`, {
        product_id: positiveIntegerFromInputOrThrow("#pull_susp_product_id", "Product ID"),
        operation_id: positiveIntegerFromInputOrThrow("#pull_susp_operation_id", "Operation ID"),
        operator_id: positiveIntegerFromInputOrThrow("#pull_susp_operator_id", "Operator ID"),
        reason: qs("#pull_susp_reason").value.trim(),
      });
    } catch (err) {
      logTo("#response_body", `Pull suspension failed: ${err.message}`);
    }
  });

  qs("#form_pull_breakdown").addEventListener("submit", async (e) => {
    e.preventDefault();
    try {
      const machine = activeMachineOrThrow("#pull_break_machine_id");
      await submitJson(`/machines/${machine}/pull_breakdown`, {
        operator_id: positiveIntegerFromInputOrThrow("#pull_break_operator_id", "Operator ID"),
        reason: qs("#pull_break_reason").value.trim(),
      });
    } catch (err) {
      logTo("#response_body", `Pull breakdown failed: ${err.message}`);
    }
  });

  qs("#btn_ping").addEventListener("click", pingServer);
  qs("#btn_clear_updates").addEventListener("click", () => {
    qs("#updates_body").innerHTML = "";
  });
}

// ─── Authentication & Profile Management ──────────────────────────────────

function renderAuthState() {
  const container = qs("#g_id_signin_container");
  const profilePill = qs("#user_profile_pill");
  const emailDisplay = qs("#user_email_display");
  const roleBadge = qs("#user_role_badge");
  const authStatus = qs("#status_auth");
  const usersTab = qs("#tab_users");

  if (currentUser) {
    container.classList.add("hidden");
    profilePill.classList.remove("hidden");
    emailDisplay.textContent = currentUser.email;
    roleBadge.textContent = currentUser.role || "unknown";
    roleBadge.className = `badge ${currentUser.role}`;

    authStatus.textContent = `AUTH - ${currentUser.email.toUpperCase()} (${(currentUser.role || "").toUpperCase()})`;

    // Show Users admin tab if user has role "admin"
    if (currentUser.role === "admin") {
      usersTab.classList.remove("hidden");
    } else {
      usersTab.classList.add("hidden");
    }
  } else {
    container.classList.remove("hidden");
    profilePill.classList.add("hidden");
    authStatus.textContent = "AUTH - NOT SIGNED IN";
    usersTab.classList.add("hidden");
  }
}

async function handleCredentialResponse(response) {
  if (!response || !response.credential) {
    logTo("#updates_body", "Google Sign-In response missing credential token");
    return;
  }

  authToken = response.credential;
  localStorage.setItem("edge_google_id_token", authToken);
  logTo("#updates_body", "Google ID token received. Verifying with server...");

  try {
    await fetchUserProfile();
    await pingServer();
    await loadMachines();
    await loadMqttFeed();
  } catch (err) {
    logTo("#updates_body", `Auth check failed: ${err.message}`);
  }
}

async function fetchUserProfile() {
  if (!authToken) {
    currentUser = null;
    renderAuthState();
    return;
  }

  try {
    const me = await api("/me");
    currentUser = me;
    renderAuthState();
    logTo("#updates_body", `Authenticated as ${me.email} [Role: ${me.role}]`);
  } catch (err) {
    currentUser = null;
    renderAuthState();
    if (err.message.includes("403") || err.message.toLowerCase().includes("pending")) {
      logTo("#updates_body", `Access Denied: ${err.message}`);
    } else {
      logTo("#updates_body", `Session validation error: ${err.message}`);
    }
    throw err;
  }
}

function signOut() {
  authToken = null;
  currentUser = null;
  localStorage.removeItem("edge_google_id_token");
  renderAuthState();
  logTo("#updates_body", "Signed out successfully.");

  // Clear data views
  qs("#machines_table tbody").innerHTML = "";
  qs("#mqtt_feed").innerHTML = "";
  qs("#machine_detail_box").innerHTML = "Select a machine to see details.";
}

function initGoogleSignIn() {
  let clientId = GOOGLE_CLIENT_ID;
  if (!clientId) {
    clientId = prompt(
      "Enter your Google OAuth Client ID (or set edge_google_client_id in localStorage):"
    );
    if (clientId) {
      localStorage.setItem("edge_google_client_id", clientId.trim());
    }
  }

  if (!clientId) {
    logTo("#updates_body", "Warning: Google Client ID is not configured. Set edge_google_client_id in localStorage to enable Google Sign-In.");
    return;
  }

  if (typeof google === "undefined" || !google.accounts || !google.accounts.id) {
    setTimeout(initGoogleSignIn, 300);
    return;
  }

  google.accounts.id.initialize({
    client_id: clientId,
    callback: handleCredentialResponse,
  });

  google.accounts.id.renderButton(qs("#g_id_signin_container"), {
    theme: "outline",
    size: "medium",
  });
}

// ─── User Management (Admin Only) ──────────────────────────────────────────

async function loadUsersList() {
  try {
    const users = await api("/users");
    const tbody = qs("#users_table tbody");
    tbody.innerHTML = "";

    users.forEach((u) => {
      const tr = document.createElement("tr");
      tr.innerHTML = `
        <td>${escapeHtml(u.email)}</td>
        <td><code>${escapeHtml(u.google_subject)}</code></td>
        <td>
          <select class="user-role-select" data-subject="${escapeHtml(u.google_subject)}">
            <option value="pending" ${u.role === "pending" ? "selected" : ""}>pending</option>
            <option value="viewer" ${u.role === "viewer" ? "selected" : ""}>viewer</option>
            <option value="operator" ${u.role === "operator" ? "selected" : ""}>operator</option>
            <option value="supervisor" ${u.role === "supervisor" ? "selected" : ""}>supervisor</option>
            <option value="admin" ${u.role === "admin" ? "selected" : ""}>admin</option>
          </select>
        </td>
        <td>${u.active ? '<span style="color: green;">ACTIVE</span>' : '<span style="color: red;">INACTIVE</span>'}</td>
        <td>
          <button class="btn-toggle-active" data-subject="${escapeHtml(u.google_subject)}" data-active="${u.active}">
            ${u.active ? "Deactivate" : "Activate"}
          </button>
          <button class="btn-delete-user" data-subject="${escapeHtml(u.google_subject)}">
            Delete
          </button>
        </td>
      `;

      // Role change dropdown event
      const roleSelect = tr.querySelector(".user-role-select");
      roleSelect.addEventListener("change", async (e) => {
        const newRole = e.target.value;
        try {
          await api(`/users/${u.google_subject}/role`, {
            method: "PUT",
            body: JSON.stringify({ role: newRole }),
          });
          logTo("#response_body", `Updated ${u.email} role to ${newRole}`);
          await loadUsersList();
        } catch (err) {
          logTo("#response_body", `Failed to update role: ${err.message}`);
          await loadUsersList();
        }
      });

      // Activate / Deactivate button event
      const toggleBtn = tr.querySelector(".btn-toggle-active");
      toggleBtn.addEventListener("click", async () => {
        const targetActive = !u.active;
        try {
          await api(`/users/${encodeURIComponent(u.google_subject)}/status`, {
            method: "PUT",
            body: JSON.stringify({ active: targetActive }),
          });
          logTo("#response_body", `${targetActive ? "Activated" : "Deactivated"} user ${u.email}`);
          await loadUsersList();
        } catch (err) {
          logTo("#response_body", `Failed to toggle active status: ${err.message}`);
        }
      });

      // Delete user button event
      const deleteBtn = tr.querySelector(".btn-delete-user");
      deleteBtn.addEventListener("click", async () => {
        if (!confirm(`Delete user ${u.email} (${u.google_subject}) from the database?`)) {
          return;
        }
        try {
          await api(`/users/${encodeURIComponent(u.google_subject)}`, {
            method: "DELETE",
          });
          logTo("#response_body", `Deleted user ${u.email}`);
          await loadUsersList();
        } catch (err) {
          logTo("#response_body", `Failed to delete user: ${err.message}`);
        }
      });

      tbody.appendChild(tr);
    });
  } catch (err) {
    logTo("#updates_body", `Failed to load users: ${err.message}`);
  }
}

async function init() {
  wireTabs();
  wireAccordions();
  wireForms();

  qs("#btn_signout").addEventListener("click", signOut);
  const refreshUsersBtn = qs("#btn_refresh_users");
  if (refreshUsersBtn) {
    refreshUsersBtn.addEventListener("click", loadUsersList);
  }

  initGoogleSignIn();

  // If a saved token is present, attempt to fetch user info and reload
  if (authToken) {
    try {
      await fetchUserProfile();
      await pingServer();
      await loadMachines();
      await loadMqttFeed();
    } catch (_) {
      // Handled in fetchUserProfile
    }
  } else {
    renderAuthState();
    await pingServer();
  }

  setInterval(async () => {
    if (authToken && currentUser) {
      await loadMachines();
      await loadMqttFeed();
      if (selectedMachine) {
        await loadMachineDetails(selectedMachine);
      }
    }
  }, 3000);
}

init();
