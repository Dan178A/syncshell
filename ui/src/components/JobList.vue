<script setup lang="ts">
import type { JobView } from '../bridge/types';

defineProps<{ jobs: JobView[] }>();

const labels: Record<JobView['status'], string> = {
  queued: 'en cola',
  running: 'en ejecución',
  succeeded: 'completado',
  failed: 'fallido',
  canceled: 'cancelado',
};
</script>

<template>
  <div class="jobs">
    <p
      v-if="jobs.length === 0"
      class="empty"
    >
      Sin trabajos todavía. Encola una sincronización para ver el progreso en vivo.
    </p>
    <article
      v-for="job in jobs"
      :key="job.id"
      class="job"
      :class="`job--${job.status}`"
    >
      <header class="job__header">
        <span class="job__id">#{{ job.id }}</span>
        <span class="job__kind">{{ job.kind }}</span>
        <span class="job__status">{{ labels[job.status] }}</span>
      </header>
      <div
        class="progress"
        role="progressbar"
        :aria-valuenow="job.progress"
        aria-valuemin="0"
        aria-valuemax="100"
      >
        <span
          class="progress__fill"
          :style="{ width: `${job.progress}%` }"
        />
      </div>
      <footer class="job__footer">
        <span>{{ job.progress }}%</span>
        <span v-if="job.attempts > 0">intento {{ job.attempts }}</span>
      </footer>
      <p
        v-if="job.error"
        class="job__error"
      >
        {{ job.error }}
      </p>
    </article>
  </div>
</template>
