<script setup lang="ts">
import { ZCard, ZSelect, ZSwitch } from '@codex-proxy/ui'
import { computed } from 'vue'
import { useI18n } from 'vue-i18n'

const { t } = useI18n({ useScope: 'global' })
const enabled = defineModel<boolean>('enabled', { required: true })
const mode = defineModel<'adaptive' | 'force'>('mode', { required: true })
const options = computed(() => [
  { label: t('settings.codexSystemPrompt.adaptive'), value: 'adaptive' as const },
  { label: t('settings.codexSystemPrompt.force'), value: 'force' as const },
])
</script>

<template>
  <ZCard :title="t('settings.codexSystemPrompt.title')" :description="t('settings.codexSystemPrompt.description')">
    <div class="grid min-w-0 gap-4.5 max-w-6xl sm:grid-cols-2 sm:items-end">
      <ZSwitch v-model="enabled" :label="t('settings.codexSystemPrompt.enabled')" />
      <div v-if="enabled" class="min-w-0">
        <label class="mb-1.5 block text-z-sm text-z-text-secondary" for="codex-system-prompt-mode">
          {{ t('settings.codexSystemPrompt.mode') }}
        </label>
        <ZSelect id="codex-system-prompt-mode" v-model="mode" :options="options" :aria-label="t('settings.codexSystemPrompt.mode')" />
      </div>
    </div>
    <p class="mt-3 text-z-sm text-z-text-secondary">
      {{ t('settings.codexSystemPrompt.help') }}
    </p>
  </ZCard>
</template>
