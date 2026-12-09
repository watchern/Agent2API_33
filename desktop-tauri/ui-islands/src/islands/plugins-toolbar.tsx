import * as React from 'react'
import {
  Button, SearchInput,
  Select, SelectContent, SelectItem, SelectTrigger, SelectValue,
} from '@ui'
import { PluginPageTools } from './plugins-page-tools'
import { t } from '../i18n'
import type { PluginViewMode } from '../../../ui-shared/plugins-store'
import type { PluginCategoryFilter } from './plugins-rows'

export type PluginSortKey = 'default' | 'installed-first' | 'downloads' | 'stars' | 'name'

function sortLabel(sort: PluginSortKey): string {
  switch (sort) {
    case 'default': return t('默认排序')
    case 'installed-first': return t('已安装优先')
    case 'downloads': return t('按下载量')
    case 'stars': return t('按热门度')
    case 'name': return t('按名称')
  }
}

/**
 * 分类下拉框的显示文案。
 *
 * `web` / `agent` 是插件的**技术形态**（网页会话型 / Agent CLI 型），不是
 * 「网页版界面 / 桌面版界面」的意思，所以文案直接用这两个词本身 —— 它们在
 * 插件生态里是通用术语，翻译成别的词反而更难认。展示统一用大驼峰 Web / Agent，
 * 与添加账号弹窗里的提供商分类口径一致。
 */
function categoryLabel(category: PluginCategoryFilter): string {
  switch (category) {
    case 'all': return t('全部')
    case 'web': return 'Web'
    case 'agent': return 'Agent'
  }
}

export const PluginPageToolbar = React.memo(function PluginPageToolbar({
  title,
  count,
  subtitle,
  search,
  sort,
  category = 'all',
  viewMode,
  selecting,
  locked,
  checking,
  scheduledMode = false,
  collectorMode = false,
  showProviderTools = true,
  updateCount,
  updateDisabled,
  onSearch,
  onSort,
  onCategory,
  onViewMode,
  onSelect,
  onUpdateAll,
  onTaskCreate,
  onInstall,
  onMissing,
  onRefresh,
  onCheck,
  onSettings,
  onDiagnostics,
}: {
  title: string
  count: number
  subtitle?: string
  search: string
  sort: PluginSortKey
  category?: PluginCategoryFilter
  viewMode: PluginViewMode
  selecting: boolean
  locked: boolean
  checking: boolean
  scheduledMode?: boolean
  collectorMode?: boolean
  showProviderTools?: boolean
  updateCount: number
  updateDisabled: boolean
  onSearch(value: string): void
  onSort(value: PluginSortKey): void
  onCategory(value: PluginCategoryFilter): void
  onViewMode(value: PluginViewMode): void
  onSelect(): void
  onUpdateAll(): void
  onTaskCreate?: () => void
  onInstall(): void
  onMissing(): void
  onRefresh(): void
  onCheck(): void
  onSettings(): void
  onDiagnostics(): void
}) {
  return (
    <div className='plugins-toolbar' role='region' aria-label={t('插件筛选和操作')}>
      <div className='flex min-w-0 flex-1 items-baseline gap-2'>
        <h2 className='m-0 truncate text-[15px] font-semibold leading-5 text-foreground'>{title}</h2>
        <span className='shrink-0 text-[12px] tabular-nums text-muted-foreground'>{t('{count} 个', { count })}</span>
        {subtitle ? (
          <span className='hidden truncate text-[11.5px] text-muted-foreground xl:inline'>· {subtitle}</span>
        ) : null}
      </div>

      <div className='plugins-toolbar-actions'>
        <SearchInput
          className='plugins-search'
          value={search}
          placeholder={scheduledMode ? t('搜索任务插件') : t('搜索插件')}
          aria-label={scheduledMode ? t('搜索任务插件') : t('搜索插件')}
          onValueChange={onSearch}
        />

        {/* 分类筛选：只在提供商面板出现 —— 定时任务与本机采集是另外两类插件，
            没有 web/agent 的说法（脚本类一律算 agent）。 */}
        {!scheduledMode && !collectorMode && showProviderTools ? (
          <Select
            value={category}
            onValueChange={next => { if (next) onCategory(next as PluginCategoryFilter) }}
          >
            <SelectTrigger className='h-[28px] w-[92px] px-2 text-xs' aria-label={t('插件分类')}>
              <SelectValue>{categoryLabel(category)}</SelectValue>
            </SelectTrigger>
            <SelectContent>
              <SelectItem value='all'>{t('全部')}</SelectItem>
              <SelectItem value='web'>Web</SelectItem>
              <SelectItem value='agent'>Agent</SelectItem>
            </SelectContent>
          </Select>
        ) : null}

        {!scheduledMode && !collectorMode && showProviderTools ? <>
          <Select value={sort} onValueChange={next => { if (next) onSort(next as PluginSortKey) }}>
            <SelectTrigger className='h-[28px] w-[108px] px-2 text-xs' aria-label={t('排序方式')}>
              <SelectValue>{sortLabel(sort)}</SelectValue>
            </SelectTrigger>
            <SelectContent>
              <SelectItem value='default'>{t('默认排序')}</SelectItem>
              <SelectItem value='installed-first'>{t('已安装优先')}</SelectItem>
              <SelectItem value='downloads'>{t('按下载量')}</SelectItem>
              <SelectItem value='stars'>{t('按热门度')}</SelectItem>
              <SelectItem value='name'>{t('按名称')}</SelectItem>
            </SelectContent>
          </Select>

          <div className='inline-flex items-center rounded-md border border-hairline bg-control p-0.5' role='group' aria-label={t('视图切换')}>
            <Button
              type='button'
              variant={viewMode === 'cards' ? 'secondary' : 'ghost'}
              size='icon-xs'
              aria-label={t('卡片视图')}
              title={t('卡片视图')}
              onClick={() => onViewMode('cards')}
            >
              <svg viewBox='0 0 24 24' className='size-3.5' fill='none' stroke='currentColor' strokeWidth='1.8' strokeLinecap='round' strokeLinejoin='round' aria-hidden='true'>
                <rect x='3.5' y='3.5' width='7' height='7' rx='1.5' />
                <rect x='13.5' y='3.5' width='7' height='7' rx='1.5' />
                <rect x='3.5' y='13.5' width='7' height='7' rx='1.5' />
                <rect x='13.5' y='13.5' width='7' height='7' rx='1.5' />
              </svg>
            </Button>
            <Button
              type='button'
              variant={viewMode === 'list' ? 'secondary' : 'ghost'}
              size='icon-xs'
              aria-label={t('列表视图')}
              title={t('列表视图')}
              onClick={() => onViewMode('list')}
            >
              <svg viewBox='0 0 24 24' className='size-3.5' fill='none' stroke='currentColor' strokeWidth='1.8' strokeLinecap='round' strokeLinejoin='round' aria-hidden='true'>
                <path d='M8 6h12M8 12h12M8 18h12' />
                <circle cx='4.2' cy='6' r='1' fill='currentColor' stroke='none' />
                <circle cx='4.2' cy='12' r='1' fill='currentColor' stroke='none' />
                <circle cx='4.2' cy='18' r='1' fill='currentColor' stroke='none' />
              </svg>
            </Button>
          </div>

          <Button variant={selecting ? 'secondary' : 'outline'} size='sm' disabled={locked} onClick={onSelect}>
            {selecting ? t('退出批量管理') : t('批量管理')}
          </Button>

          {updateCount > 0 ? (
            <Button size='sm' disabled={updateDisabled} title={t('有 {count} 个插件可更新', { count: updateCount })} onClick={onUpdateAll}>
              {t('全部更新')}
            </Button>
          ) : null}
        </> : scheduledMode && onTaskCreate ? (
          <Button size='sm' onClick={onTaskCreate}>{t('新建定时任务插件')}</Button>
        ) : null}

        <PluginPageTools
          disabled={locked}
          installDisabled={locked}
          checking={checking}
          onRefresh={onRefresh}
          onCheck={onCheck}
          onSettings={onSettings}
          onInstall={onInstall}
          onDiagnostics={onDiagnostics}
          onMissing={onMissing}
        />
      </div>
    </div>
  )
})
