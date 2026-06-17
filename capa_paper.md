Consent-Aware Participant Addition in IMS VoLTE Conference Calls: A DeviceInitiated Polling Mechanism in SIP
Shubham
CP Team
Samsung Research Institute Noida
s3.shubham@samsung.com
Inderpal Bishnoi
CP Team
Samsung Research Institute Noida
inderpal.b@samsung.com
Mohd Aasif
CP Team
Samsung Research Institute Noida
m.aasif@samsung.com
Abstract — During a VoLTE conference call the moderator can
pull a new person into the call at any moment, and nobody else on
the line gets to say yes or no. This paper proposes Consent-Aware
Participant Addition, or CAPA, a short extension to SIP that asks
the existing callers first. The moderator's phone sends a new
POLL request. Each phone already in the call replies with a vote
inside its own response. The conference server tallies the votes
and only then decides whether to invite the new person. If the vote
fails, no invitation is ever sent. Because the whole exchange
happens between the phones and the conference server, the rest of
the carrier network sees nothing unusual: it just sees an INVITE
arrive (or not) and reacts the way it always does. A Python
simulator with injected WiFi-style latency confirms the protocol
logic on groups of three to eight people, holds seven run-time
invariants over 1661 trials with zero violations, and shows a
protocol-only overhead whose median sits near 21 ms regardless
of group size.
Index Terms — IMS, VoLTE, SIP, conference call, in-call
consent, GDPR.
I. INTRODUCTION
A VoLTE conference call is held together by an application server
called the conference focus. The focus keeps a separate SIP
conversation with each phone in the call and mixes the audio. It is
also free, under the rules in 3GPP TS 24.147 [1] and IETF RFC
4353 [2], to dial in a new person on its own — without telling the
others first. That is the gap this paper tries to fix.
In a chat between friends, nobody minds. In a business call it is a
different matter. People discuss salaries, deals, and legal strategy
over modern VoLTE; quietly adding a fourth person to a private
three-way conversation can leak information that was never meant
to be shared. The right to give informed consent to such sharing is
written into Article 7 of the EU GDPR [3]. Conference PINs
guard the front door of the call, but once the door is open they do
nothing.
Consent-Aware Participant Addition, which we shorten to CAPA,
fills that gap. The moderator's handset, rather than telling the
focus "dial Dave in", sends a new request type called POLL. The
focus passes that request on to every other phone in the call. Each
phone shows a quick prompt to its user and returns the answer
inside the body of a normal SIP 200 OK. The focus counts the
votes against a configured rule and only then either sends the
standard INVITE to Dave or drops the idea. The final outcome is
then pushed to every phone using SIP MESSAGE, the standard
SIP method for delivering a self-contained body of content to a
user agent outside of any media session, defined in RFC 3428 [4].
Reusing MESSAGE rather than inventing a new notification
keeps the result delivery on a transport that every IMS handset
already implements (it is the same method that carries SMS-overIMS). Five small pieces are added to SIP for this: one new
method, three headers, one provisional response code. Nothing
else changes.
This paper contributes four things. We first specify the CAPA SIP
profile in full (Section III). We then show that the design confines
every change to the conference application server, leaving the rest
of the carrier network untouched. We next examine the trust
assumptions and adversary models under which CAPA provides a
meaningful consent guarantee (Section IV). Finally, we report a
Python simulator that confirms the protocol logic for groups of
three to eight participants, satisfies seven run-time invariants with
zero violations, and measures a protocol-only overhead that stays
essentially constant as the group grows (Sections V and VI).
The remainder of the paper is organised as follows. Section II
reviews related work. Section III defines the CAPA SIP profile.
Section IV analyses the security and threat model. Section V
describes the simulation setup. Section VI presents the results.
Section VII concludes.
II. RELATED WORK AND OUR APPROACH
The conference framework in RFC 4353 [2] and the user-agent
procedures in RFC 4579 [5] place the focus in sole charge of who
joins the call. RFC 4575 [6] lets existing members subscribe to
changes in conference state, but only after the fact. None of these
documents provides a way to gate, defer, or veto a fresh INVITE
before it goes out. Outside the carrier domain, mainstream
messaging and meeting platforms (Signal, WhatsApp, Zoom,
Microsoft Teams) have for years offered application-layer
features such as admit-from-waiting-room, host-approval, and
knock-to-join. The contribution of CAPA is to provide the
equivalent guarantee at the SIP layer, so that the same in-call
consent property is available to standards-based VoLTE and IMS
deployments without depending on the proprietary signalling of
any one application.
CAPA differs in three ways. First, it is driven from the device —
the moderator's handset starts the consent step by sending a SIP
request, and each other handset answers with a SIP response. The
network just routes the messages. Second, the whole change sits
inside SIP. It uses only the standard extension hooks of RFC 3261
[7]: a new method, new headers, a new response code. No new
interface is introduced at the policy layer, the gateways, or the
radio access. Third, the gate is positive: the candidate's INVITE is
never sent unless the vote passes. There is therefore no bearer to
tear down on a negative outcome, and no rollback to worry about.
III. THE CAPA SIP PROFILE
This section walks through CAPA in detail. We start with the flow
as seen by a user, then list the new SIP elements, define the XML
bodies, show the actual messages on the wire, and finish with how
the protocol behaves when one of the phones does not understand
it.
A. The flow from start to finish
A running example will make the rest of the section easier to
follow. Alice, Bob, and Carol are in a VoLTE conference call.
Alice is the moderator. She wants Dave to join. The conference
policy is configured for simple-majority quorum and a 30-second
timeout.
The protocol moves through five stages. (1) Initiation: Alice taps
"Add Dave" in her dialler; her handset sends a POLL request to
the conference URI carrying Dave's identity and the vote rules.
The focus replies almost immediately with a 199 Poll-Pending. (2)
Dispatch: the focus relays the POLL to Bob's and Carol's handsets
in parallel. (3) Vote collection: each handset shows a small
Approve / Reject / Abstain prompt and, when the user chooses,
returns a 200 OK with the vote inside the body. (4) Resolution:
the focus tallies the votes against the configured quorum. (5)
Delivery: on approval the focus sends Dave the standard INVITE
and replies 200 OK to Alice's POLL; on rejection no INVITE is
generated at all and Alice gets 403 Forbidden. Either way, Bob
and Carol receive the outcome by SIP MESSAGE.
Fig. 1 traces the same five stages as a SIP sequence diagram. Each
lane is labelled with its role: the moderator (Alice), the two
existing participants (Bob and Carol), and the candidate (Dave)
are all user equipment (UE) — ordinary handsets — while the
conference focus, which carries the new Polling Engine module,
is a network-side server, specifically a SIP application server
(AS). Every CAPA message in the diagram therefore travels
between a UE and the server; no message goes directly between
two handsets. The running example uses N = 2 voters for clarity,
but the same flow generalises to any N. The approval path is
drawn in full; the rejection branch is summarised in the callout at
the bottom, in which no INVITE is ever generated for the
candidate.
Fig. 1. SIP message sequence for one CAPA poll, with UE and server
roles marked.
Figs. 2 and 3 present the protocol as flowcharts: Fig. 2 the end-toend main flow of one poll, and Fig. 3 the resolution decision logic
inside the focus.
Fig. 2. CAPA protocol main flow, from POLL to outcome.
Fig. 3. Resolution decision logic inside the focus.
Fig. 2 lays out the protocol as a single end-to-end path through the
same five stages. After the moderator taps "Add Participant", the
handset sends a POLL and the focus answers with a 199 PollPending; the focus then relays the POLL to every participant and
collects an Approve, Reject, or Abstain choice from each. The
single decision diamond, "Quorum met?", is the heart of the
diagram: the YES branch sends the standard INVITE to the
candidate and a 200 OK to the moderator, while the NO branch
sends no INVITE and returns 403 Forbidden. Both branches
converge on a single SIP MESSAGE that carries the result to all
participants. The mirror-branch structure makes explicit that the
only thing the vote changes is whether the INVITE is generated;
everything downstream of the decision is identical.
Fig. 3 zooms in on the resolution step and shows the decision
logic the focus runs internally. As votes arrive they reach the first
decision, "Timeout expired?": while the timeout has not fired the
focus keeps collecting, and once it expires any participant who
has not answered is routed through "Mark as Abstain" so a silent
voter is recorded as an explicit abstention. Control then reaches
TALLY VOTES and the second decision, "Quorum rule
satisfied?": the YES branch produces the APPROVED disposition
(INVITE to candidate, 200 OK to moderator) and the NO branch
the REJECTED one (no INVITE, 403 to moderator). The two
dispositions merge into a single MESSAGE-to-all step before
completion. The key property is that the timeout path and the allvotes-received path rejoin before the tally, so the quorum rule is
always applied to a complete set of votes.
B. The five new SIP elements
CAPA adds exactly five things to SIP, all submitted for IANA
registration through the standard procedure of RFC 3261 [7]:
• POLL. The only new request method. POLL is sent from the
moderator's handset to the focus to ask for a vote, and from the
focus to each existing participant to deliver the question. POLL
never carries an SDP offer.
• Poll-ID. A header carrying a UUID generated by the focus per
RFC 4122 [8]. It ties every message of one poll together.
• Poll-Timeout. How many seconds the focus will wait before
resolving the vote on whatever has arrived. Default 30 seconds.
• Poll-Quorum. The rule for passing: "unanimous", "simplemajority", or a fraction "n/m".
• 199 Poll-Pending. A provisional response code, sent by the
focus to the moderator's handset as soon as the POLL is
accepted.
C. The XML bodies
Three short XML formats are used. poll-notification carries the
question from the focus to a participant. poll-vote carries the
answer back. poll-result carries the final outcome. Each format
gets its own MIME type.
D. The messages on the wire
Figures 4 through 6 show the three central messages of a
successful poll in our running example. Headers not relevant to
CAPA are omitted; only the moderator's POLL shows a Via line.
Fig. 4. POLL request from the moderator to the conference focus.
Fig. 5. 200 OK from a participant carrying the vote.
Fig. 6. MESSAGE from the focus announcing the outcome.
On a rejection, the moderator's final response is 403 Forbidden
carrying the same poll-result body, and no INVITE is generated at
all. Fig. 7 shows the rejection form for the same example, in
which Carol votes "reject" instead of "approve". Bob and Carol
still receive a MESSAGE carrying the result body; only the
disposition field and the vote tally differ. Dave's handset is never
contacted.
Fig. 7. 403 Forbidden carrying the rejection result to the moderator.
E. What if a handset does not know POLL?
A handset that does not implement the POLL method replies with
501 Not Implemented (standard SIP behaviour from RFC 3261
[7]). The focus catches the response and falls back to playing a
short audio prompt over that participant's existing audio channel
— for example "Alice wants to add Dave; press 1 to approve, 2 to
reject" — and collecting the digit press as DTMF. The digit is
mapped to a vote and counted in the same quorum function. No
code change is needed on the legacy handset.
F. How the network reacts
During the polling phase, only ordinary SIP routing happens: no
Diameter conversation is opened, no rule is installed on the PGW,
no bearer is built, and the IMS/EPC elements omitted from Fig. 1
(P-CSCF, S-CSCF, PCRF, gateways, radio) are never engaged.
The only message that leaves this closed loop is the post-approval
INVITE, which then drives the standard chain exactly as 3GPP
specifies — Rx to the PCRF [9], Gx to the PGW [10], and bearer
and radio setup as in TS 23.401 [11]. On a rejection no INVITE is
generated, so none of that machinery is invoked. The conference
focus is therefore the only network element that needs new code.
IV. SECURITY AND THREAT MODEL
A new SIP method that gates network-side actions deserves a
careful look at what could go wrong. This section sets out the trust
assumptions we make, names the adversaries we consider, and
discusses how CAPA holds up against each.
A. Trust assumptions
Three assumptions are inherited from the standard IMS
deployment around CAPA. First, the conference focus is trusted;
if it is compromised, no protocol that runs on top of it can save the
call. Second, every participant and the moderator are
authenticated at registration time through IMS AKA, so the SIP
From and P-Asserted-Identity headers carry verified identities
once the dialog is established. Third, the SIP transport between
each handset and its P-CSCF is protected by IPsec as specified in
3GPP TS 33.203 [12], and traffic between IMS routing nodes is
protected by IPsec under TS 33.210 [13]. CAPA does not relax
any of these; it relies on them.
B. Adversaries we consider
Four adversary models are relevant. (1) A malicious moderator
who tries to add a participant without the others' knowledge — the
very threat CAPA is built to stop. (2) A malicious participant who
tries to forge or replay votes on behalf of another participant. (3)
An on-path attacker who can read or modify SIP traffic
somewhere between two trusted nodes. (4) A network insider with
access to the SIP routing layer but not to the focus itself. We do
not consider a compromised conference focus, a compromised
transport-security layer (the IPsec protection of TS 33.203 and TS
33.210), or attacks on the underlying IMS AKA — those are out
of scope and would invalidate any consent guarantee.
C. Vote authenticity and replay
Every CAPA message carries a Poll-ID that the focus issues fresh
as a UUID per RFC 4122 [8] when the moderator's POLL arrives.
The focus binds the Poll-ID to the conference dialog and to the set
of expected voters at issuance time; a 200 OK carrying a vote is
accepted only if its Poll-ID matches an open poll and its sender is
in the expected set. A vote captured by a passive attacker cannot
be replayed against a future poll because the new poll will have a
different Poll-ID. Authenticity of the vote itself rides on the same
trust that authenticates any other SIP request from that handset: PAsserted-Identity inserted by the serving S-CSCF after IMS AKA.
Where end-to-end signalling integrity is desired across an interoperator hop, the SIP Identity scheme of RFC 8224 [14] can be
layered on without changes to CAPA.
D. Denial of service
A misbehaving moderator could try to disrupt a conference by
triggering polls repeatedly. The focus enforces a per-moderator
rate limit on POLL requests within an active conference; the
suggested default is one poll per minute, with subsequent requests
answered with 429 Too Many Requests. The focus also caps the
number of in-flight polls per conference at one. These limits are
local to the focus and do not require any change to handsets or to
IMS routing nodes.
E. Privacy of the candidate's identity
CAPA discloses the candidate's identifier — in VoLTE typically a
tel URI [15] containing the candidate's E.164 telephone number,
or the equivalent SIP-with-user=phone form — to every existing
participant before the candidate has been contacted. This is
unavoidable: the existing participants need to know who they are
voting on. A deployment that wishes to limit this disclosure can
restrict the candidate field to display name only, falling back on
operator records to resolve the full number after approval. We do
not adopt that variant in this work because it weakens the
meaningful-consent property the protocol is meant to provide.
V. SIMULATION SETUP
The data used in this study is fully synthetic and does not contain
any real or identifiable personal data. No real-world call records
or telecom datasets were directly used in creation of this data. All
entity names included in the dataset are either fictional or
anonymized and do not correspond to real individuals or
organizations.
A. Simulator architecture
CAPA was validated with a single-file Python simulator of
roughly 750 lines, using only the standard library. The moderator,
the conference focus (with the Polling Engine), and the N
participants are each modelled as an independent asyncio
coroutine running inside one operating-system process on a single
laptop. There is no network socket and no second machine: the
entities communicate through in-memory asyncio queues, with
one queue per entity acting as that entity's inbox. This keeps the
experiment fully deterministic and reproducible while still
exercising the exact message ordering, concurrency, and timeout
logic that a real distributed deployment would have. The focus
maintains per-poll state keyed by Poll-ID, dispatches the N POLL
requests concurrently with a single gather, and resolves a poll
either when all expected votes have arrived or when the PollTimeout fires, whichever comes first.
B. Latency and reaction-time model
Because no real network is present, latency is injected explicitly
on every message send. Each send awaits a delay drawn from a
model that approximates a quiet 802.11 WiFi link: a 4–12 ms
baseline one-way delay for 97% of messages, a 60–150 ms
retransmission-style spike for about 3% of messages, and a larger
200–400 ms spike for about 0.2%. On top of network delay, each
participant waits a uniform random 0.5–2.0 s before replying, to
imitate the time a human takes to read the prompt and tap a
button. The single random seed (20260101) is fixed at the top of
the file, so the entire experiment — every delay draw, every vote,
every timing measurement — reproduces byte-for-byte on re-run.
C. Experiment loop and outputs
The driver sweeps the group size N from 3 to 8 and runs four
experiments at each size, and each experiment maps directly to a
result reported later in the paper. (i) Functional correctness issues
50 polls per (N, quorum) cell with random vote distributions and
compares each disposition against an independent analytical
oracle; this produces the pass rate in Table I. (ii) On every poll of
every experiment, seven run-time invariants (Section VI-B) are
checked; their totals appear in Table II. (iii) Message accounting
counts the SIP messages exchanged per poll, plotted against N in
Fig. 7. (iv) Latency issues 100 polls per N with all participants
approving, recording both the wall-clock time and the protocolonly time (wall-clock minus the human reaction segment); these
feed Table III and Fig. 8. (v) Timeout behaviour issues polls with
one silent voter under a short configured Poll-Timeout, to confirm
the focus resolves cleanly at the deadline; this is reported in the
text of Section VI-E. The driver aggregates median, mean, and
95th-percentile statistics and writes an HTML report plus a raw
JSON file.
VI. RESULTS
A. Functional pass rate
Across 900 polls covering all three quorum rules and all six group
sizes — fifty polls per (group-size, quorum) cell with random vote
distributions — the disposition returned by the focus matched the
analytical oracle in every case. Vote tallies matched the input in
every case. Under unanimous quorum, every poll that contained at
least one reject vote was rejected. Under simple-majority quorum,
the poll passed whenever the approve count was strictly larger
than the reject count. The protocol logic is therefore functionally
correct on the prototype. Table I summarises the pass rate.
Table I
FUNCTIONAL PASS RATE BY GROUP SIZE AND QUORUM
N Quorum Trials Correct
3-8 unanimous 300 300
3-8 simple-majority 300 300
3-8 2/3 300 300
all total 900 900 (100%)
B. Protocol invariants
Going beyond the disposition check, the simulator verifies seven
run-time invariants of the protocol on every poll. The invariants
are: (I1) exactly one final response is delivered to the moderator
per poll; (I2) a MESSAGE is delivered to every voting
participant; (I3) no vote from a participant outside the expected
voter set is counted; (I4) duplicate votes from the same participant
are ignored; (I5) an INVITE is emitted if and only if the
disposition is approved; (I6) the vote tally equals the expected
voter count; (I7) the disposition matches the quorum rule applied
to the tally. Table II reports the totals across all 1661 polls
observed across the four experiments. No invariant was ever
violated.
Table II
RUN-TIME PROTOCOL INVARIANTS
ID Description Polls Viol.
I1 One final response per poll 1661 0
I2 MESSAGE to every voter 1661 0
I3 No outside-set votes counted 1661 0
I4 Duplicate votes ignored 1661 0
I5 INVITE iff approved 1661 0
I6 Tally sums to voter count 1661 0
I7 Disposition matches quorum 1661 0
C. Messages exchanged per poll
One complete CAPA poll exchanges exactly 3N + 3 SIP
messages: one POLL from moderator to focus, one 199 response,
N POLLs out to voters, N 200 OK replies in, N MESSAGE
deliveries out, and one final 200 OK or 403 to the moderator. The
post-approval INVITE that the focus issues to the candidate is the
standard SIP conference INVITE, identical to today's behaviour,
so it is not counted in CAPA's own message budget; it is shown in
Fig. 1 only to mark where the carrier-side bearer chain takes over.
Fig. 8 shows the exact CAPA-only count for each group size. The
growth is strictly linear, which makes capacity planning
straightforward for an operator.
Fig. 8. SIP messages exchanged per poll versus group size N (3N + 3).
D. Latency: wall-clock and protocol-only
Fig. 9 plots two latency curves against the group size on a shared
x-axis. The blue curve (left axis, linear) shows the median wallclock time from the moderator's POLL to the final response,
including the simulated human reaction delay at each voter. The
red curve (right axis, log) shows the median of the same trials
with the reaction-time segment subtracted — what remains is the
focus's own work plus the network's round-trips. We report
medians throughout this subsection so that the two columns are
presented on the same statistical footing; full mean and 95thpercentile distributions are listed in Table III for transparency.
The median wall-clock latency climbs gently from 1806 ms at N =
3 to 2044 ms at N = 8 — a 238 ms increase across the entire
sweep. The slope is mild because the binding constraint at each
group size is the slowest of the N reaction-time draws, which
grows only slightly with N. Even the 95th-percentile wall-clock
(Table III) stays under 2.31 s for every N ≤ 8 — well inside the
30-second default Poll-Timeout.
The protocol's own median contribution is two orders of
magnitude smaller and essentially flat across the entire range: 20.8
ms at N = 3 and 22.6 ms at N = 8, a difference of less than 2 ms.
This is the empirical signature of parallel fan-out dispatch —
adding more voters does not add work in serial, because the focus
dispatches N POLLs concurrently and the quorum function runs
only after all votes are in. The visible vertical gap between the
two curves of Fig. 9 is the human-reaction cost; the lower curve is
the protocol's cost.
Table III
LATENCY BY GROUP SIZE, 100 TRIALS PER N
N Wall
mean
Wall
med.
Wall
95%
Proto
mean
Proto
med.
Proto
95%
3 1718.8 1806.2 2091.1 36.5 20.8 141.2
4 1783.7 1849.9 2102.7 38.5 20.7 132.5
5 1876.4 1931.6 2144.2 41.4 21.5 150.3
6 1939.3 1984.1 2217.6 41.6 21.8 144.6
7 1965.4 1998.3 2202.6 37.2 21.3 127.0
8 2002.8 2044.3 2302.9 54.6 22.6 157.3
All values in milliseconds. Wall = wall-clock; Proto = protocol-only.
Fig. 9. Median wall-clock and protocol-only latency versus group size N.
E. Timeout behaviour
Thirty trials were run at N = 4 under a configured 4-second PollTimeout, with one participant told never to answer. The focus
resolved every poll at the deadline: mean wall-clock 4171 ms,
median 4131 ms, minimum 4111 ms, maximum 4521 ms. The
mean overshoot of the configured 4000 ms target is 171 ms,
attributable to the additional WiFi-delay draws on the MESSAGE
deliveries and the final response after the timer fires. One trial
overshot by 521 ms, consistent with a single large retransmission
spike in the injected delay model. In every trial the silent
participant was marked as having abstained, the simple-majority
quorum was met by the three approve votes from the responsive
participants, and the disposition was approved. No poll resolved
early; no poll hung beyond the deadline by more than half a
second.
F. What this prototype does not show
The simulator validates the protocol logic, exercises the seven
invariants, and gives a credible picture of polling-phase latency. It
does not, and cannot, support the central architectural claim of the
paper — that the IMS routing layer and the EPC are unaffected —
because none of those elements are present in the testbed. Proving
that empirically requires a follow-on build on an open-source IMS
deployment (for example Kamailio with the IMS modules,
Open5GS for the EPC, and srsRAN for the radio access). That
work is the subject of a separate study now under way.
VII. CONCLUSION
CAPA is a small SIP extension that lets the people already in a
VoLTE conference call decide whether a new person may join.
The moderator's handset asks the question; every existing handset
answers with a vote inside an ordinary SIP response; the
conference focus counts the votes and either sends or drops the
new INVITE. Only the conference server has to be upgraded,
because the rest of the carrier network only ever reacts to that
INVITE. A single-file Python simulator confirms the protocol
logic on groups of three to eight, holds all seven run-time
invariants over 1661 trials with zero violations, exchanges exactly
3N + 3 SIP messages per poll, and adds a protocol-only overhead
whose median sits near 21 ms regardless of group size. The next
step is to port the prototype to an open-source IMS and EPC
testbed and measure how the carrier-side bearer chain responds
before and after the consent gate.
REFERENCES
[1] 3GPP, "Conferencing using the IP Multimedia (IM) Core Network
(CN) subsystem; Stage 3," TS 24.147, 2020.
[2] J. Rosenberg, "A Framework for Conferencing with the Session
Initiation Protocol (SIP)," IETF RFC 4353, Feb. 2006.
[3] European Parliament and Council, "Regulation (EU) 2016/679
(General Data Protection Regulation)," Official Journal of the EU, L
119/1, 4 May 2016.
[4] B. Campbell, Ed., J. Rosenberg, H. Schulzrinne, C. Huitema, and D.
Gurle, "Session Initiation Protocol (SIP) Extension for Instant
Messaging," IETF RFC 3428, Dec. 2002.
[5] A. Johnston and O. Levin, "Session Initiation Protocol (SIP) Call
Control — Conferencing for User Agents," IETF RFC 4579 (BCP
119), Aug. 2006.
[6] J. Rosenberg, H. Schulzrinne, and O. Levin, Ed., "A Session Initiation
Protocol (SIP) Event Package for Conference State," IETF RFC 4575,
Aug. 2006.
[7] J. Rosenberg, H. Schulzrinne, G. Camarillo, A. Johnston, J. Peterson,
R. Sparks, M. Handley, and E. Schooler, "SIP: Session Initiation
Protocol," IETF RFC 3261, Jun. 2002.
[8] P. Leach, M. Mealling, and R. Salz, "A Universally Unique IDentifier
(UUID) URN Namespace," IETF RFC 4122, Jul. 2005.
[9] 3GPP, "Policy and charging control over Rx reference point," TS
29.214, 2022.
[10] 3GPP, "Policy and Charging Control architecture," TS 23.203, 2021.
[11] 3GPP, "General Packet Radio Service (GPRS) enhancements for
Evolved Universal Terrestrial Radio Access Network (E-UTRAN)
access," TS 23.401, 2022.
[12] 3GPP, "3G security; Access security for IP-based services," TS
33.203, 2022.
[13] 3GPP, "Network Domain Security (NDS); IP network layer security,"
TS 33.210, 2022.
[14] J. Peterson, C. Jennings, E. Rescorla, and C. Wendt, "Authenticated
Identity Management in the Session Initiation Protocol (SIP)," IETF
RFC 8224, Feb. 2018.
[15] H. Schulzrinne, "The tel URI for Telephone Numbers," IETF RFC
3966, Dec. 2004.