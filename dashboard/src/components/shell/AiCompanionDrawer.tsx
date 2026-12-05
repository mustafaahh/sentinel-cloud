import React, { useEffect, useRef, useState } from 'react';
import type {
  AiOrbState,
  AssistantResponse,
  AssistantTopic,
  AuthSession,
  ConnectionMode,
} from '../../types/sentinel.js';
import { ApiError, fetchAssistantExplain, triggerChaosAction } from '../../lib/api.js';
import { canApproveRecovery } from '../../lib/auth.js';
import { sampleAssistantExplain } from '../../lib/sampleData.js';
import { Drawer } from './Drawer.js';

interface ChatMessage {
  id: string;
  sender: 'user' | 'ai';
  label: string;
  text: string;
  response?: AssistantResponse;
  approved?: boolean;
}

export interface AiCompanionDrawerProps {
  open: boolean;
  onClose: () => void;
  session: AuthSession;
  connectionMode: ConnectionMode;
  onOrbStateChange: (state: AiOrbState) => void;
  onNotify: (title: string, message: string, tone?: 'violet' | 'green' | 'amber' | 'red') => void;
  onAfterRecovery: () => Promise<void>;
  onUnauthorized: () => void;
}

function inferTopic(question: string): AssistantTopic {
  const q = question.toLowerCase();
  if (q.includes('recover') || q.includes('fix') || q.includes('heal') || q.includes('clear')) {
    return 'recovery';
  }
  if (q.includes('change') || q.includes('recent') || q.includes('delta') || q.includes('event')) {
    return 'changes';
  }
  if (q.includes('next') || q.includes('recommend') || q.includes('advice') || q.includes('should')) {
    return 'next';
  }
  return 'status';
}

export const AiCompanionDrawer: React.FC<AiCompanionDrawerProps> = ({
  open,
  onClose,
  session,
  connectionMode,
  onOrbStateChange,
  onNotify,
  onAfterRecovery,
  onUnauthorized,
}) => {
  const [messages, setMessages] = useState<ChatMessage[]>([
    {
      id: 'welcome',
      sender: 'ai',
      label: '◈ SENTINEL AI · RULE-BASED COMPANION',
      text: 'Choose a topic below (Status, Changes, Next, Recovery) or ask a question. Every explanation includes backend event and metric provenance.',
    },
  ]);
  const [input, setInput] = useState('');
  const [loading, setLoading] = useState(false);
  const [approvingId, setApprovingId] = useState<string | null>(null);
  const bodyRef = useRef<HTMLDivElement | null>(null);
  const inputRef = useRef<HTMLInputElement | null>(null);

  const canApprove = canApproveRecovery(session);

  useEffect(() => {
    if (open) {
      const timer = setTimeout(() => inputRef.current?.focus(), 80);
      return () => clearTimeout(timer);
    }
    return undefined;
  }, [open]);

  useEffect(() => {
    const last = bodyRef.current?.lastElementChild;
    if (last && typeof last.scrollIntoView === 'function') {
      last.scrollIntoView({ block: 'nearest' });
    }
  }, [messages]);

  const askTopic = async (topic: AssistantTopic, questionText?: string) => {
    if (loading) return;
    const promptLabel = questionText?.trim() || `Explain ${topic}`;
    const userMsg: ChatMessage = {
      id: `u-${Date.now()}`,
      sender: 'user',
      label: session.username.toUpperCase(),
      text: promptLabel,
    };
    setMessages((prev) => [...prev, userMsg]);
    setLoading(true);
    onOrbStateChange('thinking');

    try {
      let data: AssistantResponse;
      if (connectionMode === 'simulation' || !session.token) {
        data = sampleAssistantExplain(topic);
      } else {
        data = await fetchAssistantExplain(session.token, topic, questionText);
      }
      onOrbStateChange('responding');
      setMessages((prev) => [
        ...prev,
        {
          id: `a-${Date.now()}`,
          sender: 'ai',
          label:
            connectionMode === 'simulation'
              ? '◈ SENTINEL AI · SIMULATED PROVENANCE'
              : `◈ SENTINEL AI · ${data.title.toUpperCase()}`,
          text: data.text,
          response: data,
        },
      ]);
      setTimeout(() => onOrbStateChange('idle'), 1400);
    } catch (err) {
      if (err instanceof ApiError && err.isUnauthorized) {
        onOrbStateChange('idle');
        onUnauthorized();
        return;
      }
      const fallback = sampleAssistantExplain(topic);
      onOrbStateChange('responding');
      setMessages((prev) => [
        ...prev,
        {
          id: `a-${Date.now()}`,
          sender: 'ai',
          label: '◈ SENTINEL AI · FALLBACK (CONTROLLER UNREACHABLE)',
          text: fallback.text,
          response: fallback,
        },
      ]);
      setTimeout(() => onOrbStateChange('idle'), 1400);
    } finally {
      setLoading(false);
    }
  };

  const handleApproveRecovery = async (msgId: string) => {
    if (!canApprove || connectionMode === 'simulation' || !session.token) return;
    setApprovingId(msgId);
    onOrbStateChange('executing');
    try {
      await triggerChaosAction(session.token, 'recover_all');
      setMessages((prev) =>
        prev.map((m) => (m.id === msgId ? { ...m, approved: true } : m))
      );
      onNotify(
        'Recovery executed',
        'POST /api/chaos/recover_all completed and baseline traffic restored.',
        'green'
      );
      await onAfterRecovery();
      onOrbStateChange('responding');
      setTimeout(() => onOrbStateChange('idle'), 1400);
    } catch (err) {
      if (err instanceof ApiError && err.isUnauthorized) {
        onOrbStateChange('idle');
        onUnauthorized();
        return;
      }
      const detail = err instanceof Error ? err.message : 'Recovery request failed';
      onNotify('Recovery failed', detail, 'red');
      onOrbStateChange('incident');
    } finally {
      setApprovingId(null);
    }
  };

  return (
    <Drawer
      open={open}
      onClose={onClose}
      eyebrow="SENTINEL INTELLIGENCE · RULE-BASED"
      title="AI command companion"
      footer={
        <form
          className="chat-input"
          onSubmit={(e) => {
            e.preventDefault();
            const q = input.trim();
            if (!q) return;
            setInput('');
            void askTopic(inferTopic(q), q);
          }}
        >
          <input
            ref={inputRef}
            className="field"
            value={input}
            onChange={(e) => setInput(e.target.value)}
            placeholder="Ask about status, changes, next steps, or recovery..."
            autoComplete="off"
          />
          <button type="submit" className="primary-btn" disabled={loading}>
            Send ↑
          </button>
        </form>
      }
    >
      <div className="chat-messages" ref={bodyRef}>
        {messages.map((msg) => (
          <div key={msg.id} className={`chat-msg ${msg.sender}`}>
            <small className="msg-meta">{msg.label}</small>
            <div>{msg.text}</div>

            {msg.response && msg.response.provenance.length > 0 && (
              <div className="provenance-box">
                <div className="provenance-title">Provenance (events &amp; metrics)</div>
                <div className="provenance-list">
                  {msg.response.provenance.map((p, idx) =>
                    p.kind === 'metric' ? (
                      <span key={`m-${idx}`} className="prov-chip">
                        metric:{p.name}={String(p.value ?? '—')}
                      </span>
                    ) : (
                      <span key={`e-${idx}`} className="prov-chip">
                        event:{p.id || 'n/a'} ({p.type} · {p.severity})
                      </span>
                    )
                  )}
                </div>
              </div>
            )}

            {msg.response?.approval && (
              <div className="approval-card" data-testid="recovery-approval-card">
                <div className="approval-card-row">
                  <span>Target</span>
                  <strong>{msg.response.approval.target}</strong>
                </div>
                <div className="approval-card-row">
                  <span>Scope</span>
                  <p>{msg.response.approval.scope}</p>
                </div>
                <div className="approval-card-row">
                  <span>Rollback note</span>
                  <p className="muted">{msg.response.approval.rollback_note}</p>
                </div>

                {canApprove ? (
                  <button
                    type="button"
                    className="primary-btn"
                    disabled={
                      msg.approved ||
                      approvingId === msg.id ||
                      connectionMode === 'simulation'
                    }
                    onClick={() => void handleApproveRecovery(msg.id)}
                  >
                    {msg.approved
                      ? 'Recovery approved ✓'
                      : approvingId === msg.id
                        ? 'Executing recover_all...'
                        : 'Approve recovery (recover_all)'}
                  </button>
                ) : (
                  <div className="small muted mono">
                    Operator or Admin role required to approve recovery.
                  </div>
                )}
              </div>
            )}
          </div>
        ))}
      </div>

      <div className="quick-prompts">
        <button type="button" onClick={() => void askTopic('status')}>
          Status summary
        </button>
        <button type="button" onClick={() => void askTopic('changes')}>
          Recent changes
        </button>
        <button type="button" onClick={() => void askTopic('next')}>
          Next actions
        </button>
        <button type="button" onClick={() => void askTopic('recovery')}>
          Recovery plan
        </button>
      </div>
    </Drawer>
  );
};
