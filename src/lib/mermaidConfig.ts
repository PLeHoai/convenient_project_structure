import mermaid from 'mermaid';

let initialized = false;

export function ensureMermaidInitialized() {
  if (initialized) {
    return;
  }
  mermaid.initialize({
    startOnLoad: false,
    securityLevel: 'strict',
    theme: 'base',
    fontFamily: 'Public Sans, system-ui, sans-serif',
    themeVariables: {
      primaryColor: '#EFF6FF',
      primaryBorderColor: '#2563EB',
      primaryTextColor: '#0F172A',
      lineColor: '#475569',
      secondaryColor: '#F8FAFC',
      tertiaryColor: '#FFFFFF',
      actorBkg: '#FFFFFF',
      actorBorder: '#2563EB',
      actorTextColor: '#0F172A',
      actorLineColor: '#CBD5E1',
      signalColor: '#1E293B',
      signalTextColor: '#0F172A',
      labelBoxBkgColor: '#F8FAFC',
      labelBoxBorderColor: '#CBD5E1',
      labelTextColor: '#334155',
      noteBkgColor: '#EFF6FF',
      noteBorderColor: '#93C5FD',
      noteTextColor: '#1E3A8A',
      activationBkgColor: '#DBEAFE',
      activationBorderColor: '#2563EB',
      fontSize: '13px',
    },
    flowchart: {
      useMaxWidth: true,
      htmlLabels: true,
      curve: 'basis',
      nodeSpacing: 44,
      rankSpacing: 52,
    },
    sequence: {
      useMaxWidth: true,
      diagramMarginX: 20,
      diagramMarginY: 16,
      actorMargin: 44,
      boxMargin: 10,
      noteMargin: 10,
      messageMargin: 34,
      mirrorActors: false,
    },
  });
  initialized = true;
}
