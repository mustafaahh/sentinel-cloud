import React from 'react';
import type { AiOrbState } from '../../types/sentinel.js';

export interface AiOrbProps {
  state: AiOrbState;
  onClick: () => void;
}

const STATE_LABELS: Record<AiOrbState, string> = {
  idle: 'SENTINEL AI · READY',
  thinking: 'SENTINEL AI · THINKING',
  responding: 'SENTINEL AI · RESPONDING',
  incident: 'SENTINEL AI · INCIDENT',
  executing: 'SENTINEL AI · EXECUTING',
};

const STATE_GLYPHS: Record<AiOrbState, string> = {
  idle: '✧',
  thinking: '◌',
  responding: '◈',
  incident: '!',
  executing: '⚡',
};

export const AiOrb: React.FC<AiOrbProps> = ({ state, onClick }) => (
  <>
    <div className="ai-label" data-testid="ai-orb-label">
      {STATE_LABELS[state]}
    </div>
    <button
      type="button"
      className="ai-orb"
      id="aiOrb"
      data-state={state}
      aria-label="Open AI command companion"
      onClick={onClick}
    >
      {STATE_GLYPHS[state]}
    </button>
  </>
);
