import { useEffect, useId, useRef, useState } from 'react'
import { formatINR } from '../lib/format'
import { supabase } from '../lib/supabase'
import { must } from '../lib/useLoad'
import styles from './PaymentAmount.module.css'

export default function PaymentAmount({ payment, onSaved, paise = false }) {
  const [editing, setEditing] = useState(false)
  const adjusted = payment.amount !== payment.spending_amount
  const amount = formatINR(payment.spending_amount, { paise: paise || adjusted })
  const merchant = payment.merchant || 'this payment'

  if (payment.amount === null || !Number.isFinite(Number(payment.amount)) || Number(payment.amount) < 0) {
    return <span className="num">{amount}</span>
  }

  return (
    <>
      <button type="button" className={`btn btn-text ${styles.amount}`} onClick={() => setEditing(true)}
        aria-label={`${amount}. Edit spending for ${merchant}`} title="Edit spending amount">
        <span className="num">{amount}</span>
      </button>
      {adjusted && <span className={`small muted ${styles.original}`}>Paid {formatINR(payment.amount, { paise: true })}</span>}
      {editing && <SpendingEditor payment={payment} merchant={merchant} onSaved={onSaved}
        onClose={() => setEditing(false)} />}
    </>
  )
}

function SpendingEditor({ payment, merchant, onSaved, onClose }) {
  const dialogRef = useRef(null)
  const inputId = useId()
  const [saving, setSaving] = useState(false)
  const [error, setError] = useState(null)
  const [split, setSplit] = useState(false)
  const [people, setPeople] = useState('2')
  const [manualAmount, setManualAmount] = useState(String(payment.spending_amount))
  const count = Number(people)
  const validCount = Number.isSafeInteger(count) && count >= 2
  const paidPaise = Math.round(Number(payment.amount) * 100)
  const splitAmount = validCount ? Math.round(paidPaise / count) / 100 : null

  useEffect(() => {
    const dialog = dialogRef.current
    dialog.showModal()
    return () => dialog.close()
  }, [])

  const save = async (amount) => {
    setSaving(true)
    setError(null)
    try {
      await must(supabase.rpc('set_payment_spending', { p_silver_id: payment.id, p_amount: amount }))
    } catch (err) {
      setError(err.message)
      setSaving(false)
      return
    }
    onClose()
    onSaved()
  }

  return (
    <dialog ref={dialogRef} className="sheet" aria-labelledby={`${inputId}-title`}
      onCancel={e => { e.preventDefault(); if (!saving) onClose() }}
      onClick={e => { if (e.target === dialogRef.current && !saving) onClose() }}>
      <form className={styles.form} onSubmit={e => {
        e.preventDefault()
        if (!saving && (!split || validCount)) save(split ? splitAmount : Number(manualAmount))
      }}>
        <h2 id={`${inputId}-title`}>Edit spending for {merchant}</h2>
        <p className="muted">Originally paid {formatINR(payment.amount, { paise: true })}</p>
        <label>
          <input type="checkbox" checked={split} disabled={saving}
            onChange={e => setSplit(e.target.checked)} /> Split equally
        </label>
        {split ? <div className="field" key="split">
          <label htmlFor={inputId}>Number of people, including you</label>
          <input id={inputId} className="input" type="number" inputMode="numeric"
            min="2" step="1" required disabled={saving} value={people}
            onChange={e => setPeople(e.target.value)} />
          <p className="muted" aria-live="polite">
            {validCount && `Your share is ${formatINR(splitAmount, { paise: true })}`}
          </p>
        </div> : <div className="field" key="manual">
          <label htmlFor={inputId}>Counts toward spending (₹)</label>
          <input id={inputId} name="share" className="input" type="number" inputMode="decimal"
            min="0" max={payment.amount} step="0.01" value={manualAmount}
            onChange={e => setManualAmount(e.target.value)}
            required autoFocus disabled={saving} />
        </div>}
        {error && <p role="alert" className="help-error">{error}</p>}
        <div className={styles.actions}>
          <button type="submit" className="btn btn-primary" disabled={saving || (split && !validCount)}>{saving ? 'Saving' : 'Save'}</button>
          {payment.amount !== payment.spending_amount && (
            <button type="button" className="btn" onClick={() => save(null)} disabled={saving}>Use original amount</button>
          )}
          <button type="button" className="btn btn-text" onClick={onClose} disabled={saving}>Cancel</button>
        </div>
      </form>
    </dialog>
  )
}
