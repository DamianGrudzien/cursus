import { LitElement, html, css } from 'lit';
import { JsonRpc } from 'jsonrpc';
import { columnBodyRenderer } from '@vaadin/grid/lit.js';
import '@vaadin/grid';
import '@vaadin/button';

/**
 * DEAD events (oldest first, without payloads) with a per-row Requeue action, which resets the
 * event to PENDING with a fresh set of attempts (JdbcOutboxRepository.requeueDeadEvent).
 */
export class QwcOutboxDead extends LitElement {

    jsonRpc = new JsonRpc(this);

    static styles = css`
        :host { display: flex; flex-direction: column; gap: 1em; padding: 1em; height: 100%; }
        vaadin-grid { flex: 1; }
        .error { color: var(--lumo-error-text-color); white-space: pre-wrap; }
    `;

    static properties = {
        _events: { state: true },
        _message: { state: true },
    };

    connectedCallback() {
        super.connectedCallback();
        this._refresh();
    }

    _refresh() {
        this.jsonRpc.getDeadEvents({ offset: 0, limit: 200 })
            .then(response => { this._events = response.result; })
            .catch(error => { this._message = 'Could not load DEAD events: ' + (error?.error?.message ?? error); });
    }

    _requeue(id) {
        this.jsonRpc.requeueDeadEvent({ id })
            .then(response => {
                this._message = response.result ? `Requeued ${id}.` : `${id} is no longer DEAD.`;
                this._refresh();
            })
            .catch(error => { this._message = 'Requeue failed: ' + (error?.error?.message ?? error); });
    }

    render() {
        if (!this._events) {
            return html`<div>${this._message ?? 'Loading…'}</div>`;
        }
        return html`
            <div>${this._events.length} DEAD event(s)${this._events.length === 200 ? ' (first 200)' : ''}.
                ${this._message ?? ''}</div>
            <vaadin-grid .items=${this._events} theme="row-stripes" column-reordering-allowed>
                <vaadin-grid-column path="createdAt" header="Created" auto-width></vaadin-grid-column>
                <vaadin-grid-column path="eventType" header="Type" auto-width></vaadin-grid-column>
                <vaadin-grid-column path="aggregateType" header="Aggregate type" auto-width></vaadin-grid-column>
                <vaadin-grid-column path="aggregateId" header="Aggregate id" auto-width></vaadin-grid-column>
                <vaadin-grid-column path="retryCount" header="Attempts" auto-width></vaadin-grid-column>
                <vaadin-grid-column header="Last error"
                    ${columnBodyRenderer(e => html`<span class="error">${e.lastError ?? ''}</span>`, [])}></vaadin-grid-column>
                <vaadin-grid-column header="" auto-width frozen-to-end
                    ${columnBodyRenderer(e => html`<vaadin-button theme="small" @click=${() => this._requeue(e.id)}>Requeue</vaadin-button>`, [])}>
                </vaadin-grid-column>
            </vaadin-grid>
            <vaadin-button @click=${this._refresh}>Refresh</vaadin-button>`;
    }
}
customElements.define('qwc-outbox-dead', QwcOutboxDead);
