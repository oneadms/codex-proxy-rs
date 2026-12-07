<script setup lang="ts">
import { ZCard, ZFormItem, ZInput } from '@codex-proxy/ui'
import { useI18n } from 'vue-i18n'

const { t } = useI18n({ useScope: 'global' })
const multiplier = defineModel<string>({ required: true })
</script>

<template>
  <ZCard :title="t('settings.cacheUsage.title')">
    <div class="grid min-w-0 gap-4.5 max-w-6xl sm:grid-cols-2">
      <ZFormItem prop="cachedTokensMultiplier" :label="t('settings.cacheUsage.multiplier')" :description="t('settings.cacheUsage.help')">
        <ZInput v-model="multiplier" :aria-label="t('settings.cacheUsage.multiplier')" inputmode="decimal">
          <template #suffix>
            ×
          </template>
        </ZInput>
      </ZFormItem>
    </div>
  </ZCard>
</template>
