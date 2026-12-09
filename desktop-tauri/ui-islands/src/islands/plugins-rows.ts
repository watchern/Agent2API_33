import { pluginFailed, startupForPack, type PluginStartupSnapshot } from '../../../ui-shared/plugin-startup'
import type { ScriptPackage, ScriptPluginsState, ScriptRecommendation, ScriptUpdate } from '../../../ui-shared/plugins'
import { packSelectionKey, scriptSelectionKey } from '../../../ui-shared/plugins-batch-items'
import { scriptPublisher, type PluginStatusFilter } from '../../../ui-shared/plugins-filters'
import {
  isRecommendationInstalled, recommendedDescription, scriptPluginDescription, scriptPluginName, scriptSourceLabel,
} from '../../../ui-shared/plugins-script-display'
import type { PluginTranslate } from '../../../ui-shared/plugins-store'
import type { PluginRailKey } from './plugins-rail'
import { packLoadFailed, pluginDescription, pluginName } from './plugins-shared'
import type { PluginSortKey } from './plugins-toolbar'
import type { HostState, PackSummary, PluginUpdate, StorePlugin } from './plugins-types'

export type UnifiedBucket =
  | 'community'
  | 'wasm-community'
  | 'custom-sources'
  | 'magpie-official'
  | 'magpie-recommended'
  | 'magpie-third-party'

export type ProviderEcosystemFilter = 'all' | 'agent2api' | 'magpie' | 'custom'
export type Agent2ApiTierFilter = 'all' | 'official' | 'community'
export type MagpieTierFilter = 'all' | 'official' | 'recommended' | 'community'

/**
 * 插件分类筛选：全部 / web / agent。
 *
 * ── 分类从哪里来 ────────────────────────────────────────────
 * 两个来源，优先取前者：
 *   · 已安装的原生包：`PackSummary.providerCategory`（后端读 pack.json 的
 *     `provider_category`，camelCase 契约；缺省按 agent 算 —— 后端
 *     `ProviderCategory::default()` 就是 Agent）。
 *   · 商店条目（未安装 / 社区 / 自定义源）：`StorePlugin.category`，后端已把
 *     缺省与 `provider` 归一成 `agent`，另有 `local_collector` /
 *     `scheduled_task` 两个非提供商分类（那两类走各自的面板，不进这里）。
 *
 * 脚本类行（script-installed / script-recommended）没有分类概念，一律算
 * `agent` —— 那是定时任务脚本，不参与 web/agent 的区分。
 */
export type PluginCategoryFilter = 'all' | 'web' | 'agent'

/** 行的实际分类：web / agent / 其它（定时任务、本机采集等非提供商插件）。 */
export type PluginRowCategory = 'web' | 'agent' | 'other'

function normalizeRowCategory(raw: string | null | undefined): PluginRowCategory | null {
  const value = (raw || '').trim().toLowerCase()
  if (value === 'web') return 'web'
  if (value === 'agent' || value === 'provider') return 'agent'
  return null
}

/**
 * 从商店条目推分类。返回 null 表示「不是提供商插件」（定时任务 / 本机采集）。
 */
export function storeItemCategory(item: StorePlugin): PluginRowCategory | null {
  return normalizeRowCategory(item.category)
}

/**
 * 从已安装包推分类。`providerCategory` 缺省按 agent 算 —— 后端把没写
 * `provider_category` 的包当 Agent 处理，前端必须跟这条默认一致，否则
 * 「已安装」页和「商店」页对同一个包会给出不同分类。
 */
export function packCategory(pack: PackSummary): PluginRowCategory {
  return normalizeRowCategory(pack.providerCategory) ?? 'agent'
}

export type ProviderFilterState = {
  ecosystem: ProviderEcosystemFilter
  agent2apiTier: Agent2ApiTierFilter
  magpieTier: MagpieTierFilter
  onlyTrusted: boolean
  installStatus: PluginStatusFilter
  /** 分类筛选（全部 / web / agent）。默认 'all'，不改变既有行为。 */
  pluginCategory: PluginCategoryFilter
}

export type ProviderCounts = {
  total: number
  installed: number
  updatable: number
  error: number
  agent2apiTotal: number
  agent2apiOfficial: number
  agent2apiCommunity: number
  magpieTotal: number
  magpieOfficial: number
  magpieRecommended: number
  magpieCommunity: number
  customTotal: number
}

export type UnifiedPluginRow = (
  | { kind: 'native-installed'; pack: PackSummary; store?: StorePlugin }
  | { kind: 'native-store'; item: StorePlugin }
  | { kind: 'script-installed'; pack: ScriptPackage }
  | { kind: 'script-recommended'; item: ScriptRecommendation }
) & {
  key: string
  selectionKey: string
  bucket: UnifiedBucket
  installed: boolean
  updatable: boolean
  errored: boolean
  name: string
  stars: number
  downloads: number
  searchText: string
  /** 分类（web / agent / other）。other = 定时任务、本机采集这类非提供商插件。 */
  category: PluginRowCategory
}

const zhCollator = new Intl.Collator('zh-CN')

const BUCKET_ORDER: Record<UnifiedBucket, number> = {
  community: 0,
  'wasm-community': 1,
  'custom-sources': 2,
  'magpie-official': 3,
  'magpie-recommended': 4,
  'magpie-third-party': 5,
}

function packBucket(pack: PackSummary): UnifiedBucket {
  if (pack.source?.kind === 'community_wasm') return 'wasm-community'
  if (pack.source?.kind === 'custom_source' || pack.source?.kind === 'github_repo') return 'custom-sources'
  return 'community'
}

function storeBucket(item: StorePlugin): UnifiedBucket {
  if (item.sourceKind === 'community_wasm') return 'wasm-community'
  if (item.sourceKind === 'custom_source') return 'custom-sources'
  return 'community'
}

function scriptBucket(item: ScriptPackage | ScriptRecommendation): UnifiedBucket {
  const pub = scriptPublisher(item)
  if (pub === 'official') return 'magpie-official'
  if (pub === 'recommended') return 'magpie-recommended'
  return 'magpie-third-party'
}

function allSummaryTexts(summary?: Record<string, string> | null): string[] {
  if (!summary || typeof summary !== 'object') return []
  return Object.values(summary).filter((value): value is string => typeof value === 'string' && value.trim().length > 0)
}

export function sortRows(rows: UnifiedPluginRow[], sortBy: PluginSortKey): UnifiedPluginRow[] {
  const list = [...rows]
  if (sortBy === 'name') {
    return list.sort((a, b) => zhCollator.compare(a.name, b.name))
  }
  if (sortBy === 'downloads') {
    return list.sort((a, b) =>
      b.downloads - a.downloads
      || b.stars - a.stars
      || Number(b.installed) - Number(a.installed)
      || zhCollator.compare(a.name, b.name))
  }
  if (sortBy === 'stars') {
    return list.sort((a, b) => b.stars - a.stars || Number(b.installed) - Number(a.installed) || zhCollator.compare(a.name, b.name))
  }
  if (sortBy === 'installed-first') {
    return list.sort((a, b) =>
      Number(b.installed) - Number(a.installed)
      || Number(b.updatable) - Number(a.updatable)
      || BUCKET_ORDER[a.bucket] - BUCKET_ORDER[b.bucket]
      || b.stars - a.stars)
  }
  return list.sort((a, b) =>
    Number(b.errored) - Number(a.errored)
    || Number(b.updatable) - Number(a.updatable)
    || Number(b.installed) - Number(a.installed)
    || BUCKET_ORDER[a.bucket] - BUCKET_ORDER[b.bucket]
    || b.stars - a.stars)
}

export function indexScriptRecommendations(recommendations: ScriptRecommendation[]): Map<string, ScriptRecommendation[]> {
  const map = new Map<string, ScriptRecommendation[]>()
  for (const item of recommendations) {
    const list = map.get(item.name)
    if (list) list.push(item)
    else map.set(item.name, [item])
  }
  return map
}

export function indexScriptPackages(packages: ScriptPackage[]): Map<string, ScriptPackage[]> {
  const map = new Map<string, ScriptPackage[]>()
  for (const pack of packages) {
    const list = map.get(pack.name)
    if (list) list.push(pack)
    else map.set(pack.name, [pack])
  }
  return map
}

export function buildUnifiedRows({
  packs,
  storeById,
  storePlugins,
  communityWasmPlugins = [],
  customSourcePlugins = [],
  host,
  updatesById,
  scripts,
  scriptItems,
  recommendations,
  missingScripts,
  startupSnapshot: _startupSnapshot,
  t,
}: {
  packs: PackSummary[]
  storeById: Map<string, StorePlugin>
  storePlugins: StorePlugin[]
  communityWasmPlugins?: StorePlugin[]
  customSourcePlugins?: StorePlugin[]
  host: HostState | undefined
  updatesById: Map<string, PluginUpdate>
  scripts: ScriptPluginsState | undefined
  scriptItems: ScriptPackage[]
  recommendations: ScriptRecommendation[]
  missingScripts: ScriptRecommendation[]
  startupSnapshot: PluginStartupSnapshot | null
  t: PluginTranslate
}): { allRows: UnifiedPluginRow[]; providerCounts: ProviderCounts } {
  const allRows: UnifiedPluginRow[] = []
  const recsByName = indexScriptRecommendations(recommendations)
  const scriptUpdates = new Map<string, ScriptUpdate>()
  for (const item of scripts?.updates?.updates || []) {
    if (item.available === true) scriptUpdates.set(item.id, item)
  }

  for (const pack of packs) {
    const entry = storeById.get(pack.id)
    const startup = startupForPack(pack.id, pack.startup)
    const packHost = pack.host === undefined ? host : pack.host
    const errored = Boolean(
      pack.updateRequired || !pack.entryPresent
      || (pack.enabled && packLoadFailed(startup, packHost))
    )
    const name = pluginName(pack.id, entry?.name || pack.name)
    const searchText = [
      pack.id,
      name,
      pluginDescription(pack.id, entry?.description || pack.description),
      entry?.repository || '',
      ...pack.providers.map(provider => `${provider.id} ${t(provider.label)}`),
    ].join(' ').toLocaleLowerCase()
    allRows.push({
      kind: 'native-installed',
      pack,
      store: entry,
      key: `native-installed:${pack.id}`,
      selectionKey: packSelectionKey(pack.id),
      bucket: packBucket(pack),
      installed: true,
      updatable: updatesById.get(pack.id)?.available === true,
      errored,
      name,
      stars: typeof entry?.stars === 'number' && Number.isFinite(entry.stars) ? entry.stars : 0,
      downloads: typeof entry?.downloads === 'number' && Number.isFinite(entry.downloads) ? entry.downloads : 0,
      searchText,
      // 商店条目带 category 时以它为准（商店是权威目录）；没有就跟随后端
      // 对 pack.json 的判定 —— 没写 provider_category 的包按 agent 算。
      category: (entry ? storeItemCategory(entry) : null) ?? packCategory(pack),
    })
  }

  for (const item of [...storePlugins, ...communityWasmPlugins, ...customSourcePlugins]) {
    const name = pluginName(item.id, item.name)
    const searchText = [
      item.id,
      name,
      pluginDescription(item.id, item.description),
      item.repository || '',
      item.sourceName || '',
      ...(item.providers || []).map(provider => `${provider.id} ${provider.label || ''}`),
    ].join(' ').toLocaleLowerCase()
    const bucket = storeBucket(item)
    const keySuffix = item.sourceKind === 'custom_source' && item.sourceId
      ? `${item.sourceId}:${item.id}`
      : `${bucket}:${item.id}`
    allRows.push({
      kind: 'native-store',
      item,
      key: `native-store:${keySuffix}`,
      selectionKey: packSelectionKey(item.id),
      bucket,
      installed: false,
      updatable: false,
      errored: false,
      name,
      stars: typeof item.stars === 'number' && Number.isFinite(item.stars) ? item.stars : 0,
      downloads: typeof item.downloads === 'number' && Number.isFinite(item.downloads) ? item.downloads : 0,
      searchText,
      // 商店条目没写 category 的（老目录）按 agent 算，与后端缺省一致。
      category: storeItemCategory(item) ?? 'agent',
    })
  }

  for (const pack of scriptItems) {
    const startup = startupForPack(pack.id, pack.startup)
    const errored = Boolean(pack.enabled && (pluginFailed(startup) || startup?.phase === 'blocked' || (!startup && pack.error)))
    const matched = recsByName.get(pack.name)?.find(item => isRecommendationInstalled(item, [pack]))
    const matchedList = matched ? [matched] : []
    const name = scriptPluginName(pack, matchedList, t)
    const searchText = [
      pack.id,
      pack.name,
      pack.repository,
      pack.source?.kind === 'github' ? pack.source.repository : '',
      name,
      scriptPluginDescription(pack, matchedList, t),
      ...allSummaryTexts(pack.summary),
      ...allSummaryTexts(matched?.summary),
      scriptSourceLabel(pack, t),
      ...pack.providers.map(provider => `${provider.id} ${provider.label} ${t(provider.label)}`),
    ].join(' ').toLocaleLowerCase()
    allRows.push({
      kind: 'script-installed',
      pack,
      key: `script-installed:${pack.id}`,
      selectionKey: scriptSelectionKey(pack),
      bucket: scriptBucket(pack),
      installed: true,
      updatable: scriptUpdates.has(pack.id),
      errored,
      name,
      stars: typeof pack.stars === 'number' && Number.isFinite(pack.stars) ? pack.stars : 0,
      downloads: typeof pack.downloads === 'number' && Number.isFinite(pack.downloads)
        ? pack.downloads
        : (typeof matched?.downloads === 'number' && Number.isFinite(matched.downloads) ? matched.downloads : 0),
      searchText,
      // 脚本插件没有 web/agent 之分（那是原生提供商的分类维度），一律算 agent。
      category: 'agent',
    })
  }

  for (const item of missingScripts) {
    const searchText = [
      item.name,
      item.source,
      item.repository,
      item.label,
      t(item.label),
      scriptSourceLabel(item, t),
      ...item.providers,
      recommendedDescription(item, t),
      ...allSummaryTexts(item.summary),
    ].join(' ').toLocaleLowerCase()
    allRows.push({
      kind: 'script-recommended',
      item,
      key: `script-recommended:${item.name}:${item.source || ''}`,
      selectionKey: scriptSelectionKey(item),
      bucket: scriptBucket(item),
      installed: false,
      updatable: false,
      errored: false,
      name: item.label,
      stars: typeof item.stars === 'number' && Number.isFinite(item.stars) ? item.stars : 0,
      downloads: typeof item.downloads === 'number' && Number.isFinite(item.downloads) ? item.downloads : 0,
      searchText,
      // 同上：脚本推荐没有 web/agent 之分。
      category: 'agent',
    })
  }

  const providerCounts: ProviderCounts = {
    total: allRows.length,
    installed: 0,
    updatable: 0,
    error: 0,
    agent2apiTotal: 0,
    agent2apiOfficial: 0,
    agent2apiCommunity: 0,
    magpieTotal: 0,
    magpieOfficial: 0,
    magpieRecommended: 0,
    magpieCommunity: 0,
    customTotal: 0,
  }
  for (const row of allRows) {
    if (row.installed) {
      providerCounts.installed++
      if (row.updatable) providerCounts.updatable++
      if (row.errored) providerCounts.error++
    }
    if (row.bucket === 'community') {
      providerCounts.agent2apiTotal++
      providerCounts.agent2apiOfficial++
    } else if (row.bucket === 'wasm-community') {
      providerCounts.agent2apiTotal++
      providerCounts.agent2apiCommunity++
    } else if (row.bucket === 'custom-sources') {
      providerCounts.customTotal++
    } else if (row.bucket === 'magpie-official') {
      providerCounts.magpieTotal++
      providerCounts.magpieOfficial++
    } else if (row.bucket === 'magpie-recommended') {
      providerCounts.magpieTotal++
      providerCounts.magpieRecommended++
    } else {
      providerCounts.magpieTotal++
      providerCounts.magpieCommunity++
    }
  }

  return { allRows, providerCounts }
}

function matchesProviderFilters(row: UnifiedPluginRow, filters: ProviderFilterState): boolean {
  if (filters.ecosystem === 'agent2api') {
    if (row.bucket !== 'community' && row.bucket !== 'wasm-community') return false
    if (filters.agent2apiTier === 'official' && row.bucket !== 'community') return false
    if (filters.agent2apiTier === 'community' && row.bucket !== 'wasm-community') return false
  } else if (filters.ecosystem === 'magpie') {
    if (row.bucket !== 'magpie-official' && row.bucket !== 'magpie-recommended' && row.bucket !== 'magpie-third-party') return false
    if (filters.magpieTier === 'official' && row.bucket !== 'magpie-official') return false
    if (filters.magpieTier === 'recommended' && row.bucket !== 'magpie-recommended') return false
    if (filters.magpieTier === 'community' && row.bucket !== 'magpie-third-party') return false
  } else if (filters.ecosystem === 'custom') {
    if (row.bucket !== 'custom-sources') return false
  } else if (filters.onlyTrusted) {
    if (row.bucket !== 'community' && row.bucket !== 'magpie-official' && row.bucket !== 'magpie-recommended') return false
  }

  if (filters.installStatus === 'installed' && !row.installed) return false
  if (filters.installStatus === 'missing' && row.installed) return false
  if (filters.installStatus === 'updatable' && !(row.installed && row.updatable)) return false
  return true
}

export function filterAndSortRows(
  allRows: UnifiedPluginRow[],
  rail: PluginRailKey,
  filters: ProviderFilterState,
  keyword: string,
  sortBy: PluginSortKey,
  /**
   * 分类筛选是否生效。工具栏的分类下拉框只在提供商面板可见（下拉框不可见
   * 时却仍在过滤，列表就会莫名其妙少东西），所以这个开关由调用方按
   * 「面板是否可见」判定传进来 —— 见 plugins-rail 的 `showsProviderPanel`。
   */
  categoryFilterEnabled = true,
): UnifiedPluginRow[] {
  const filtered = allRows.filter(row => {
    if (rail === 'installed' && !row.installed) return false
    if (rail === 'updatable' && !(row.installed && row.updatable)) return false
    if (rail === 'error' && !(row.installed && row.errored)) return false
    if (rail === 'providers' && !matchesProviderFilters(row, filters)) return false
    if (rail === 'scheduled' || rail === 'local-collectors' || rail === 'client-collectors') return false
    // 分类筛选（全部 / web / agent）放在 rail 判断**之外**：下拉框在工具栏上，
    // 「已安装」「可更新」「异常」「插件」这几个视角都会显示它，筛选必须跟着
    // 一起生效 —— 否则会出现「下拉框能选、列表不动」。
    // 'other'（定时任务 / 本机采集）不是提供商，不参与 web/agent 的区分。
    if (categoryFilterEnabled && filters.pluginCategory !== 'all' && row.category !== filters.pluginCategory) return false
    return !keyword || row.searchText.includes(keyword)
  })
  return sortRows(filtered, sortBy)
}
