import type { ActiveView } from '../types';

export type NavGroupId = 'concepts' | 'practices';

export interface NavItemConfig {
  id: ActiveView;
  label: string;
  group: NavGroupId;
  groupLabel: string;
}

export interface NavGroupConfig {
  id: NavGroupId;
  label: string;
  items: NavItemConfig[];
}

export const NAV_GROUPS: NavGroupConfig[] = [
  {
    id: 'concepts',
    label: 'Concepts',
    items: [
      { id: 'overview', label: 'Modules & Proto', group: 'concepts', groupLabel: 'Concepts' },
      { id: 'architecture', label: 'Architecture & ADRs', group: 'concepts', groupLabel: 'Concepts' },
      { id: 'sequences', label: 'Sequence Flows', group: 'concepts', groupLabel: 'Concepts' },
      { id: 'wire', label: 'CloudEvents & Raw Wire', group: 'concepts', groupLabel: 'Concepts' },
      { id: 'comparison', label: 'v1 vs v2 Comparison', group: 'concepts', groupLabel: 'Concepts' },
    ],
  },
  {
    id: 'practices',
    label: 'Practices',
    items: [
      { id: 'customizer', label: 'Customizer Builder', group: 'practices', groupLabel: 'Practices' },
      { id: 'yaml', label: 'Spring YAML', group: 'practices', groupLabel: 'Practices' },
      { id: 'guide', label: 'Integration Guide', group: 'practices', groupLabel: 'Practices' },
    ],
  },
];

export const ORDERED_NAV_ITEMS: NavItemConfig[] = NAV_GROUPS.flatMap((group) => group.items);

export function findNavItem(view: ActiveView): NavItemConfig {
  return ORDERED_NAV_ITEMS.find((item) => item.id === view) ?? ORDERED_NAV_ITEMS[0];
}

export function getAdjacentNavItems(view: ActiveView): {
  previous: NavItemConfig | null;
  next: NavItemConfig | null;
} {
  const index = ORDERED_NAV_ITEMS.findIndex((item) => item.id === view);
  if (index === -1) {
    return { previous: null, next: null };
  }
  return {
    previous: index > 0 ? ORDERED_NAV_ITEMS[index - 1] : null,
    next: index < ORDERED_NAV_ITEMS.length - 1 ? ORDERED_NAV_ITEMS[index + 1] : null,
  };
}
