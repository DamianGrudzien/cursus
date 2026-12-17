import { LitElement, html, css } from 'lit';
import { JsonRpc } from 'jsonrpc';
import { columnBodyRenderer } from '@vaadin/grid/lit.js';
import '@vaadin/grid';
import '@vaadin/button';

/**
 * DEAD events (oldest first, without payloads) with a per-row Requeue action, which resets the
 * event to PENDING with a fresh set of attempts (OutboxAdministration.requeueDeadEvent).
 */
export class QwcOutboxDead extends LitElement {

    jsonRpc = new JsonRpc(this);

    static styles = css`
        :host { display: flex; flex-direction: column; gap: 1em; padding: 1em; height: 100%; }
        vaadin-grid { flex: 1; }
        /* Two lines at most; the full text is in the tooltip. */
        .error {
            color: var(--lumo-error-text-color);
            display: -webkit-box;
            -webkit-line-clamp: 2;
            -webkit-box-orient: vertical;
            overflow: hidden;
            white-space: normal;
            word-break: break-word;
        }
    `;

    static properties = {
        _events: { state: true },
        _message: { state: true },
        _error: { state: true },
    };

    connectedCallback() {
        super.connectedCallback();
        this._refresh();
    }

    _refresh() {
        this.jsonRpc.getDeadEvents({ offset: 0, limit: 200 })
            .then(response => { this._events = response.result; this._error = null; })
            .catch(error => { this._error = 'Could not load DEAD events: ' + (error?.error?.message ?? error); });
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
            return this._error
                ? html`<div>${this._error}</div><vaadin-button @click=${this._refresh}>Retry</vaadin-button>`
                : html`<div>Loading…</div>`;
        }
        return html`
            <div>${this._events.length} DEAD event(s)${this._events.length === 200 ? ' (first 200)' : ''}.
                ${this._error ?? this._message ?? ''}</div>
            <vaadin-grid .items=${this._events} theme="row-stripes" column-reordering-allowed>
                <!-- Fixed widths for the identifiers, so that the error gets the rest of the row
                     (with auto widths the identifiers take it, next to the frozen action column).
                     rem, not em: the grid applies the width to every cell, and em would resolve
                     against each cell's font size, misaligning the (smaller) header row. -->
                <vaadin-grid-column path="createdAt" header="Created" width="13rem" flex-grow="0"></vaadin-grid-column>
                <vaadin-grid-column path="eventType" header="Type" width="9rem" flex-grow="0"></vaadin-grid-column>
                <vaadin-grid-column path="aggregateType" header="Aggregate type" width="8rem" flex-grow="0"></vaadin-grid-column>
                <vaadin-grid-column path="aggregateId" header="Aggregate id" width="12rem" flex-grow="0"></vaadin-grid-column>
                <vaadin-grid-column path="retryCount" header="Attempts" width="5rem" flex-grow="0"></vaadin-grid-column>
                <vaadin-grid-column header="Last error" width="14rem" flex-grow="1"
                    ${columnBodyRenderer(e => html`<span class="error" title=${e.lastError ?? ''}>${e.lastError ?? ''}</span>`, [])}></vaadin-grid-column>
                <vaadin-grid-column header="" width="8rem" flex-grow="0" frozen-to-end
                    ${columnBodyRenderer(e => html`<vaadin-button theme="small" @click=${() => this._requeue(e.id)}>Requeue</vaadin-button>`, [])}>
                </vaadin-grid-column>
            </vaadin-grid>
            <vaadin-button @click=${this._refresh}>Refresh</vaadin-button>`;
    }
}
customElements.define('qwc-outbox-dead', QwcOutboxDead);
