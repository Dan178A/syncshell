<script setup lang="ts">
type Tone = 'ok' | 'warn' | 'danger' | 'muted';

withDefaults(
  defineProps<{
    label: string;
    value: string;
    hint?: string;
    tone?: Tone;
  }>(),
  { hint: '', tone: 'ok' },
);
</script>

<template>
  <article class="card">
    <span class="card__label">{{ label }}</span>
    <strong
      class="card__value"
      :class="`tone-${tone}`"
    >{{ value }}</strong>
    <span
      v-if="hint"
      class="card__hint"
    >{{ hint }}</span>
  </article>
</template>
