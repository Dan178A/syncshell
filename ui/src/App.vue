<script setup lang="ts">
import { computed, onMounted, onUnmounted } from 'vue';
import { createBridge } from './bridge';
import StatusCard from './components/StatusCard.vue';
import JobList from './components/JobList.vue';
import { createPanelStore } from './stores/panel';

const bridge = createBridge();
const panel = createPanelStore(bridge);
const { state, activeJobs } = panel;

const walOk = computed(() => state.status?.database.wal === true);
const online = computed(() => state.status?.network.online === true);
const candidate = computed(() => state.status?.update.candidateVersion ?? null);
const pendingSwap = computed(() => state.status?.update.pendingSwap === true);
const databasePath = computed(() => state.status?.database.path ?? 'abriendo base local…');
const journalMode = computed(() =>
  state.status ? `${state.status.database.journalMode.toUpperCase()} · SQLite` : 'SQLite',
);
const onlineLabel = computed(() => (online.value ? 'En línea' : 'Sin conexión'));
const serverLabel = computed(() => state.status?.network.server ?? 'servidor no configurado');
const candidateLabel = computed(() => {
  if (pendingSwap.value) {
    return 'swap .pending al reiniciar';
  }
  return candidate.value ? `candidata ${candidate.value}` : 'sin candidata comprobada';
});
const updateHint = computed(() => {
  if (!state.status) {
    return 'Sin datos del núcleo todavía.';
  }
  return candidate.value
    ? `Lista para instalar la versión ${candidate.value}.`
    : 'Comprueba el manifiesto configurado en SYNCSHELL_MANIFEST_URL.';
});

onMounted(() => {
  void panel.start();
});

onUnmounted(() => {
  void panel.stop();
});
</script>

<template>
  <div class="shell">
    <header class="topbar">
      <div class="brand">
        <span
          class="brand__mark"
          aria-hidden="true"
        />
        <div>
          <h1>SyncShell</h1>
          <p>Panel de estado offline-first</p>
        </div>
      </div>
      <div class="badges">
        <span
          class="badge"
          :class="state.connected ? 'badge--ok' : 'badge--danger'"
        >
          {{ state.connected ? 'núcleo conectado' : 'núcleo sin respuesta' }}
        </span>
        <span class="badge badge--muted">puente {{ bridge.mode }}</span>
        <span
          class="badge"
          :class="walOk ? 'badge--ok' : 'badge--danger'"
        >
          {{ walOk ? 'WAL activo' : 'WAL inactivo' }}
        </span>
      </div>
    </header>

    <main class="content">
      <p
        v-if="state.error"
        class="alert"
        role="alert"
      >
        <strong>{{ state.error.code }}</strong>
        <span>{{ state.error.message }}</span>
      </p>

      <section
        class="grid"
        aria-label="Resumen del núcleo"
      >
        <StatusCard
          label="Base local"
          :value="journalMode"
          :hint="databasePath"
          :tone="walOk ? 'ok' : 'danger'"
        />
        <StatusCard
          label="Outbox pendiente"
          :value="String(state.status?.outbox.pending ?? 0)"
          :hint="`${state.status?.outbox.synced ?? 0} sincronizados · cursor ${state.status?.outbox.lastCursor ?? 0}`"
          tone="warn"
        />
        <StatusCard
          label="Red"
          :value="onlineLabel"
          :hint="serverLabel"
          :tone="online ? 'ok' : 'warn'"
        />
        <StatusCard
          label="Versión instalada"
          :value="state.status?.update.currentVersion ?? '—'"
          :hint="candidateLabel"
          :tone="pendingSwap ? 'warn' : 'muted'"
        />
      </section>

      <section class="panel">
        <header class="panel__header">
          <div>
            <h2>Trabajos</h2>
            <p>{{ activeJobs.length }} activos · {{ state.jobs.length }} en total</p>
          </div>
          <button
            class="button"
            type="button"
            :disabled="state.loading"
            @click="panel.enqueueSync()"
          >
            Encolar sincronización
          </button>
        </header>
        <JobList :jobs="state.jobs" />
      </section>

      <section class="panel">
        <header class="panel__header">
          <div>
            <h2>Actualización</h2>
            <p>{{ updateHint }}</p>
          </div>
          <div class="actions">
            <button
              class="button button--ghost"
              type="button"
              :disabled="state.loading"
              @click="panel.checkUpdate()"
            >
              Comprobar
            </button>
            <button
              class="button"
              type="button"
              :disabled="state.loading || !candidate"
              @click="panel.applyUpdate()"
            >
              Aplicar
            </button>
          </div>
        </header>
        <p
          v-if="state.update?.notes"
          class="notes"
        >
          {{ state.update.notes }}
        </p>
        <p
          v-if="state.report"
          class="notes"
        >
          {{ state.report.version }} ·
          {{ state.report.healthcheckPassed ? 'healthcheck OK' : 'healthcheck pendiente' }} ·
          {{ state.report.installed.length }} archivos
          <template v-if="state.report.pending.length">
            · {{ state.report.pending.length }} en .pending
          </template>
        </p>
      </section>

      <p
        v-if="state.message"
        class="statusline"
      >
        {{ state.message }}
      </p>
    </main>

    <footer class="footer">
      <span>SQLite WAL · outbox idempotente · actualizador atómico</span>
      <span>los eventos de progreso llegan por IPC, sin sondeos</span>
    </footer>
  </div>
</template>
