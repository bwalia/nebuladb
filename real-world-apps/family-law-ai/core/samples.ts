/**
 * Three invented cases at different stages, so the app opens with a working
 * caseload. No real person, case or account is used.
 */
import type { Account, Case, CaseDoc, Statement, Txn, Workspace } from "./types.ts";

export const DEMO_DATE = "2027-03-10";

const MONTHS = ["2026-02", "2026-03", "2026-04", "2026-05", "2026-06", "2026-07", "2026-08", "2026-09", "2026-10", "2026-11", "2026-12", "2027-01"];

/** Twelve months of one account, with running balances worked out. Pence. */
function months(opening: number, salary: number, bills: [string, number], spend: number[], extra: Record<string, Txn[]>): Statement[] {
  let balance = opening;
  return MONTHS.map((month, i) => {
    const txns: Txn[] = [
      { date: `${month}-01`, text: "SALARY", pence: salary },
      { date: `${month}-03`, text: bills[0], pence: -bills[1] },
      ...(extra[month] ?? []),
      { date: `${month}-20`, text: "CARD PAYMENTS", pence: -spend[i] },
    ].sort((a, b) => a.date.localeCompare(b.date));
    const start = balance;
    balance += txns.reduce((s, t) => s + t.pence, 0);
    return { month, opening: start, closing: balance, txns };
  });
}
const pay = (month: string, day: string, text: string, pence: number): Record<string, Txn[]> => ({ [month]: [{ date: `${month}-${day}`, text, pence: -pence }] });

// ---------------------------------------------------------------- Morgan: first appointment

function morganAccount(): Account {
  const list = months(1420000, 385000, ["JOINT BILLS ACCOUNT 5530", 165000], [142055, 151210, 138890, 149975, 160340, 155120, 147665, 139980, 158230, 171545, 144510, 146020], {
    ...pay("2026-05", "24", "TRANSFER SM SAVER 8841", 150000), ...pay("2026-06", "24", "TRANSFER SM SAVER 8841", 200000), ...pay("2026-07", "15", "CASH WITHDRAWAL", 90000),
    ...pay("2026-08", "24", "TRANSFER SM SAVER 8841", 250000), ...pay("2026-10", "24", "TRANSFER SM SAVER 8841", 250000), ...pay("2026-11", "24", "TRANSFER SM SAVER 8841", 250000), ...pay("2026-12", "24", "TRANSFER SM SAVER 8841", 250000),
  });
  // November's page is misread by £400, and September is missing, so the checks have something to find.
  list.find((s) => s.month === "2026-11")!.txns.find((t) => t.text === "CARD PAYMENTS")!.pence += 40000;
  return { holder: "other", last4: "2207", listed: ["2207", "5530"], months: list.filter((s) => s.month !== "2026-09") };
}

const MORGAN_DOCS: CaseDoc[] = [
  { id: "d01", title: "Case summary (ES1)", kind: "case summary", section: "Preliminary", date: "2027-03-08", pages: 4, from: "joint", include: true, text: "Draft joint case summary. Neither party has a lawyer. Married in June 2012, separated in February 2026. Both work. One child aged 11. The main issues are whether the home is sold, how pensions are treated, and an account ending 8841." },
  { id: "d02", title: "Asset schedule (ES2)", kind: "asset schedule", section: "Preliminary", date: "2027-03-08", pages: 3, from: "joint", include: true, text: "Draft joint schedule of assets, debts and pensions. The home, cash and pensions are listed. The ring, the wristwatch, the account ending 8841 and the loan from Alex's parent have no agreed value." },
  { id: "d03", title: "Chronology", kind: "chronology", section: "Preliminary", date: "2027-03-06", pages: 12, from: "client", include: true, text: "Alex's draft chronology. June 2012 marriage. March 2014 bought the family home with a mortgage. 2015 child born. February 2026 separation. November 2026 mediation information meeting. January 2027 Form A issued." },
  { id: "d04", title: "Statement of issues", kind: "issues", section: "Preliminary", date: "2027-03-07", pages: 2, from: "client", include: true, text: "Alex's draft statement of issues. Should the home be sold or transferred to Alex? How should the difference in pensions be dealt with? What is the account ending 8841? Is the loan from Alex's parent a debt that must be repaid?" },
  { id: "d05", title: "Form A", kind: "application", section: "Applications and orders", date: "2027-01-04", pages: 12, from: "client", include: true, text: "Alex's application for a financial order, issued on 5 January 2027. It asks for orders about property, a lump sum and pension sharing. It confirms that a mediation information meeting took place." },
  { id: "d06", title: "Notice of first appointment", kind: "order", section: "Applications and orders", date: "2027-01-08", pages: 2, from: "court", include: true, text: "The first appointment is listed for 1 April 2027 at 10am. Both parties must attend. Financial statements must be exchanged at least 35 days before the hearing." },
  { id: "d07", title: "Alex's Form E", kind: "form e", section: "Statements", date: "2027-02-22", pages: 28, from: "client", include: true, text: "Alex's financial statement. Net income £2,480 a month. ISA £38,200, current account £4,310, a car, an engagement ring and a pension of £61,000. Says £10,000 is owed to a parent. Wants to stay in the home until the child is 18." },
  { id: "d08", title: "Sam's Form E", kind: "form e", section: "Statements", date: "2027-02-23", pages: 31, from: "other", include: true, text: "Sam's financial statement. Net income £3,850 a month. Lists the current account ending 2207, fixed savings of £22,000, a credit card debt of £7,250 and a pension of £248,000. Says the home should be sold and the money divided. Does not list an account ending 8841." },
  { id: "d09", title: "Three estate agents' appraisals", kind: "valuation", section: "Expert reports", date: "2027-02-15", pages: 9, from: "joint", include: true, text: "Three local estate agents appraised the family home at £625,000, £640,000 and £655,000. These are marketing appraisals, not a surveyor's valuation. A single joint expert could be instructed if a value cannot be agreed." },
  { id: "d10", title: "Pension transfer value letters", kind: "pension letter", section: "Other", date: "2027-01-25", pages: 6, from: "joint", include: true, text: "Pension providers' letters. Alex's workplace pension has a transfer value of £61,000. Sam's workplace pension has a transfer value of £248,000." },
  { id: "d11", title: "Sam's bank statements", kind: "bank statements", section: "Other", date: "2027-02-23", pages: 34, from: "other", include: true, text: "Sam's current account statements from February 2026 to January 2027, attached to Form E. The statement for September 2026 is missing. There are transfers to an account ending 8841." },
  { id: "d12", title: "WhatsApp messages with Sam", kind: "messages", section: "Other", date: "2026-10-14", pages: 46, from: "client", include: true, text: "Exported messages between Alex and Sam, March to October 2026, mostly about school pick-ups and household bills. On 2 October 2026 Sam wrote: 'I have put some money aside for a deposit.'" },
  { id: "d13", title: "Sam's settlement offer, without prejudice", kind: "settlement letter", section: "Other", date: "2027-02-10", pages: 2, from: "other", include: true, text: "A letter marked without prejudice, with a settlement offer. The judge deciding the case at a final hearing must not see it." },
  { id: "d14", title: "Photos of ring and wristwatch", kind: "photographs", section: "Other", date: "2027-01-30", pages: 5, from: "client", include: false, text: "Photos of an engagement ring and a wristwatch, with a page from the home insurance schedule that lists the ring at £6,800." },
];

const morgan = (): Case => ({
  id: "morgan", sample: true, client: "Alex Morgan", other: "Sam Morgan", stage: "first", hearing: "2027-04-01",
  summary: "Alex asks for orders about the home, a lump sum and pension sharing. Neither has a lawyer. One child, aged 11, lives with each parent in turn.",
  home: { appraisals: [625000, 640000, 655000], mortgage: 212400, saleCostPct: 2 },
  assets: [
  { id: "isa", label: "ISA", owner: "client", kind: "cash", value: 38200, grade: "B", evidence: "Statement, 31 January 2027" },
  { id: "alex-current", label: "Current account ending 7719", owner: "client", kind: "cash", value: 4310, grade: "B", evidence: "Statement, 31 January 2027" },
  { id: "car", label: "Family car", owner: "client", kind: "item", value: 11500, grade: "C", evidence: "Printed price guide" },
  { id: "ring", label: "Engagement ring", owner: "client", kind: "item", value: 6800, grade: "D", evidence: "Photo and insurance schedule", note: "Insurance shows the cost of replacing it. The price it would sell for is usually lower." },
  { id: "parent-loan", label: "Loan from Alex's parent", owner: "client", kind: "debt", value: -10000, grade: "E", evidence: "Alex's word only", note: "No written agreement or repayments shown. The court may ask whether it really has to be repaid." },
  { id: "sam-current", label: "Current account ending 2207", owner: "other", kind: "cash", value: 8144.6, grade: "B", evidence: "Statement, 31 January 2027" },
  { id: "sam-savings", label: "Fixed savings", owner: "other", kind: "cash", value: 22000, grade: "B", evidence: "Statement, 31 January 2027" },
  { id: "sam-card", label: "Credit card", owner: "other", kind: "debt", value: -7250, grade: "B", evidence: "Statement, 28 January 2027" },
  { id: "watch", label: "Wristwatch", owner: "other", kind: "item", value: null, grade: "E", evidence: "Photo only", note: "A photo shows that an item exists. It cannot show whether it is genuine or what it is worth." },
  { id: "saver-8841", label: "Account ending 8841", owner: "other", kind: "cash", value: null, grade: "E", evidence: "Seen on Sam's statements", note: "Not listed in Sam's Form E. Ask about it." },
  { id: "alex-pension", label: "Workplace pension", owner: "client", kind: "pension", value: 61000, grade: "B", evidence: "Transfer value letter" },
  { id: "sam-pension", label: "Workplace pension", owner: "other", kind: "pension", value: 248000, grade: "B", evidence: "Transfer value letter" },
  ],
  account: morganAccount(), docs: structuredClone(MORGAN_DOCS), done: ["forme"], log: [],
  tasks: [{ id: "t1", text: "Ask the pension providers for updated transfer values", due: "2027-03-12", done: false }, { id: "t2", text: "Call Support Through Court about help on the day", due: "2027-03-19", done: false }],
});

// ---------------------------------------------------------------- Okafor and Reid: settlement hearing

const doc = (id: string, title: string, kind: CaseDoc["kind"], section: CaseDoc["section"], date: string, pages: number, from: CaseDoc["from"], include: boolean, text: string): CaseDoc => ({ id, title, kind, section, date, pages, from, include, text });

const OKAFOR_DOCS: CaseDoc[] = [
  doc("d01", "Case summary (ES1)", "case summary", "Preliminary", "2027-03-05", 4, "joint", true, "Draft joint case summary. Married in August 2017, separated in May 2026. No children. The home is rented. The main issues are Daniel's redundancy payment, the joint loan, and a car bought after separation."),
  doc("d02", "Asset schedule (ES2)", "asset schedule", "Preliminary", "2027-03-05", 2, "joint", true, "Draft joint schedule. Savings, a redundancy payment, two cars, a joint loan and two pensions. The value of Daniel's camera equipment is not agreed."),
  doc("d03", "Chronology", "chronology", "Preliminary", "2027-03-02", 5, "client", true, "Grace's chronology. August 2017 marriage. May 2026 separation. July 2026 Daniel's redundancy. October 2026 Form A issued. January 2027 first appointment."),
  doc("d04", "Statement of issues", "issues", "Preliminary", "2027-03-02", 2, "client", true, "Is the redundancy payment of £41,500 shared? Who repays the joint loan? Should each keep their own car and pension?"),
  doc("d05", "Position statement for the settlement hearing", "position statement", "Preliminary", "2027-03-08", 6, "client", true, "Grace's position. She seeks a fair division of the savings and the redundancy payment, and for the joint loan to be repaid from joint money first. She is open to a clean break."),
  doc("d06", "Form A", "application", "Applications and orders", "2026-10-06", 11, "client", true, "Grace's application for a financial order, issued on 6 October 2026. It asks for a lump sum."),
  doc("d07", "Order from the first appointment", "order", "Applications and orders", "2027-01-14", 3, "court", true, "Order of 14 January 2027. The settlement hearing (FDR) is listed for 23 March 2027 at 11am. Each party must give details of all offers. Daniel must provide the redundancy letter by 5 February 2027."),
  doc("d08", "Grace's Form E", "form e", "Statements", "2026-12-08", 24, "client", true, "Grace's financial statement. Net income £2,910 a month as a nurse. Savings £18,400, a car worth £7,900 and an NHS pension of £96,000."),
  doc("d09", "Daniel's Form E", "form e", "Statements", "2026-12-09", 26, "other", true, "Daniel's financial statement. Redundancy in July 2026 with a payment of £41,500. Now self-employed as a photographer. Savings £12,750, a car worth £16,200, camera equipment and a pension of £38,500."),
  doc("d10", "Daniel's redundancy letter", "letter", "Other", "2026-07-10", 2, "other", true, "Letter from Daniel's former employer confirming redundancy on 10 July 2026 and a payment of £41,500 after tax."),
  doc("d11", "Daniel's offer letter, without prejudice", "settlement letter", "Other", "2027-02-26", 2, "other", false, "A letter marked without prejudice with an offer to settle. It can be shown to the judge at the settlement hearing, but not at a final hearing."),
  doc("d12", "Pension letters", "pension letter", "Other", "2026-11-20", 4, "joint", true, "Grace's NHS pension has a transfer value of £96,000. Daniel's workplace pension has a transfer value of £38,500."),
];

const okafor = (): Case => ({
  id: "okafor", sample: true, client: "Grace Okafor", other: "Daniel Reid", stage: "fdr", hearing: "2027-03-23",
  summary: "Grace asks for a lump sum and a clean break. No children, and the home is rented. Daniel was made redundant after they separated.",
  home: null,
  assets: [
    { id: "g-sav", label: "Savings", owner: "client", kind: "cash", value: 18400, grade: "B", evidence: "Statement, 31 January 2027" },
    { id: "g-car", label: "Grace's car", owner: "client", kind: "item", value: 7900, grade: "C", evidence: "Printed price guide" },
    { id: "d-red", label: "Redundancy payment", owner: "other", kind: "cash", value: 41500, grade: "B", evidence: "Employer's letter, 10 July 2026" },
    { id: "d-sav", label: "Savings", owner: "other", kind: "cash", value: 12750, grade: "B", evidence: "Statement, 31 January 2027" },
    { id: "d-car", label: "Car bought after separation", owner: "other", kind: "item", value: 16200, grade: "C", evidence: "Printed price guide" },
    { id: "d-cam", label: "Camera equipment", owner: "other", kind: "item", value: null, grade: "E", evidence: "Listed in Form E without a value", note: "Used for Daniel's work. Ask for an insurance schedule or receipts." },
    { id: "loan", label: "Joint loan", owner: "joint", kind: "debt", value: -14600, grade: "B", evidence: "Lender's letter, 2 February 2027" },
    { id: "g-pen", label: "NHS pension", owner: "client", kind: "pension", value: 96000, grade: "B", evidence: "Transfer value letter" },
    { id: "d-pen", label: "Workplace pension", owner: "other", kind: "pension", value: 38500, grade: "B", evidence: "Transfer value letter" },
  ],
  account: {
    holder: "other", last4: "6614", listed: ["6614", "0932"],
    months: months(640000, 264000, ["RENT", 112000], [88020, 91245, 86310, 97480, 102035, 94870, 99115, 90560, 87940, 95325, 118790, 92610], { ...pay("2026-08", "12", "TRANSFER SAVINGS 0932", 120000), ...pay("2026-11", "05", "CASH WITHDRAWAL", 75000) }),
  },
  docs: structuredClone(OKAFOR_DOCS), done: ["offers"], log: [],
  tasks: [{ id: "t1", text: "Chase the insurance schedule for the camera equipment", due: "2027-03-09", done: false }],
});

// ---------------------------------------------------------------- Shah and Lindqvist: final hearing

const SHAH_DOCS: CaseDoc[] = [
  doc("d01", "Case summary (ES1)", "case summary", "Preliminary", "2027-03-01", 6, "joint", true, "Draft joint case summary. Married in April 2005, separated in January 2025. Two children aged 17 and 14. The settlement hearing in December 2026 did not resolve the case. The main issues are the value of Erik's design company and where Priya and the children will live."),
  doc("d02", "Asset schedule (ES2)", "asset schedule", "Preliminary", "2027-03-01", 4, "joint", true, "Draft joint schedule. The family home, savings, Erik's company and two pensions. The company's value is taken from the joint expert's report."),
  doc("d03", "Chronology", "chronology", "Preliminary", "2027-02-20", 8, "client", true, "Priya's chronology. April 2005 marriage. 2011 Erik set up Lindqvist Design Ltd. January 2025 separation. December 2026 settlement hearing without agreement."),
  doc("d04", "Statement of issues", "issues", "Preliminary", "2027-02-20", 2, "client", true, "What is Erik's company worth, and can money be taken out of it? Should the home be kept until the younger child is 18? How should pensions be shared?"),
  doc("d05", "Form A", "application", "Applications and orders", "2026-03-11", 12, "client", true, "Priya's application for a financial order, issued on 11 March 2026, for orders about property, a lump sum, maintenance and pension sharing."),
  doc("d06", "Order listing the final hearing", "order", "Applications and orders", "2026-12-10", 4, "court", true, "Order of 10 December 2026. Final hearing listed for 18 May 2027 for two days. Witness statements limited to 25 pages by 16 April 2027. The joint expert must answer written questions by 2 April 2027."),
  doc("d07", "Priya's Form E", "form e", "Statements", "2026-05-20", 33, "client", true, "Priya's financial statement. Net income £3,240 a month as a teacher. Savings £26,900 and a teachers' pension of £184,000. She wants to stay in the home until the younger child is 18."),
  doc("d08", "Erik's Form E", "form e", "Statements", "2026-05-21", 41, "other", true, "Erik's financial statement. Drawings of about £5,100 a month from Lindqvist Design Ltd, of which he owns all the shares. Savings £61,300 and a pension of £72,500. He puts the company at £95,000."),
  doc("d09", "Joint expert's report on Lindqvist Design Ltd", "valuation", "Expert reports", "2026-11-05", 44, "joint", true, "Report by the single joint expert. The shares are worth £168,000 on a maintainable earnings basis. About £30,000 could be taken out without harming the business. The report is 44 pages with appendices."),
  doc("d10", "Estate agents' appraisals", "valuation", "Expert reports", "2026-10-12", 6, "joint", true, "Two estate agents appraised the family home at £785,000 and £815,000."),
  doc("d11", "Pension letters", "pension letter", "Other", "2026-09-30", 7, "joint", true, "Priya's teachers' pension has a transfer value of £184,000. Erik's personal pension has a transfer value of £72,500."),
  doc("d12", "Emails about the school fees", "messages", "Other", "2026-11-18", 18, "client", false, "Emails between Priya and Erik about who pays the school trip and sixth form costs."),
];

const shah = (): Case => ({
  id: "shah", sample: true, client: "Priya Shah", other: "Erik Lindqvist", stage: "final", hearing: "2027-05-18",
  summary: "Priya asks to stay in the home until the younger child is 18, and for maintenance and pension sharing. Two children, aged 17 and 14. Erik owns a design company.",
  home: { appraisals: [785000, 815000], mortgage: 148300, saleCostPct: 2 },
  assets: [
    { id: "p-sav", label: "Savings", owner: "client", kind: "cash", value: 26900, grade: "B", evidence: "Statement, 31 January 2027" },
    { id: "e-sav", label: "Savings", owner: "other", kind: "cash", value: 61300, grade: "B", evidence: "Statement, 31 January 2027" },
    { id: "co", label: "Shares in Lindqvist Design Ltd", owner: "other", kind: "business", value: 168000, grade: "A", evidence: "Joint expert's report, 5 November 2026", note: "The expert says about £30,000 could be taken out without harming the business." },
    { id: "art", label: "Paintings", owner: "joint", kind: "item", value: 9000, grade: "D", evidence: "Insurance schedule", note: "Insurance shows the cost of replacing them. The price they would sell for is usually lower." },
    { id: "p-pen", label: "Teachers' pension", owner: "client", kind: "pension", value: 184000, grade: "B", evidence: "Transfer value letter" },
    { id: "e-pen", label: "Personal pension", owner: "other", kind: "pension", value: 72500, grade: "B", evidence: "Transfer value letter" },
  ],
  account: null,
  docs: structuredClone(SHAH_DOCS), done: [], log: [],
  tasks: [{ id: "t1", text: "Send written questions to the joint expert", due: "2027-03-17", done: false }, { id: "t2", text: "Write my own witness statement, up to 25 pages", due: "2027-04-16", done: false }],
});

export const sampleWorkspace = (): Workspace => ({ today: DEMO_DATE, cases: [okafor(), morgan(), shah()] });
