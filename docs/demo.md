# Demo script (about 10 minutes)

Start the stack 5 minutes early so there is data on screen.

1. **The company.** Open the storefront (:8000). Register, sign in, buy something. Use card
   `4111111111111111`, any future expiry, any CVV. Only test cards, never a real one.
2. **The problem.** Open the console (:8080). The left column is what the services actually log:
   your password, card number, CVV and session token.
3. **The fix.** The right column is the same record after SafeStream. The services did not change.
   The same value always gets the same token, so analysts can still join on it.
4. **Proof.** Press *Check the log store for leaks*. It searches stored logs for every customer's
   name, email, phone and address, the test cards, and token, password and CVV patterns.
5. **Bad input.** The *Dead-lettered* counter rises when a half-written record arrives (one per
   twenty customers). It is held back, not passed through.
6. **Outage.** `docker compose stop safestream`. Shoppers are unaffected and nothing raw reaches
   the log store. `docker compose start safestream` and the lag drains to zero.
7. **An honest limit.** In `deploy/field-rules.json` delete the `"message"` line, then
   `docker compose restart safestream`. New receipt emails now keep the customer's name, and the
   leak check reports `full_name`. Restore the line and restart. (The check still counts the
   records stored in between.)

To go faster: `CUSTOMERS_PER_SECOND=5 docker compose up -d traffic`.
