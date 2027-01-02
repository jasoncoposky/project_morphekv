---- MODULE MorphekvSyncWalTrace ----
EXTENDS MorphekvSyncWal, MorphekvSyncWalTraceData, Naturals, Sequences

VARIABLE specularPc

TraceInit ==
    /\ specularPc = 0
    /\ Init

TraceLocalPut(st) ==
    LET n == st.node
    IN /\ n \in Nodes
       /\ st.val \in Values
       /\ ~st.tomb
       /\ st.hasHlc
       /\ st.walDirty
       /\ st.keyWall = st.clkWall
       /\ st.keyLog = st.clkLog
       /\ st.keyNode = n
       /\ st.clkWall >= physClock[n]
       /\ HlcGt(st.clkWall, st.clkLog, hlcWall[n], hlcLog[n])
       /\ physClock' = [physClock EXCEPT ![n] = IF st.clkWall > @ THEN st.clkWall ELSE @]
       /\ hlcWall' = [hlcWall EXCEPT ![n] = st.clkWall]
       /\ hlcLog' = [hlcLog EXCEPT ![n] = st.clkLog]
       /\ memVal' = [memVal EXCEPT ![n] = st.val]
       /\ memTomb' = [memTomb EXCEPT ![n] = FALSE]
       /\ memHasHlc' = [memHasHlc EXCEPT ![n] = TRUE]
       /\ memHlcWall' = [memHlcWall EXCEPT ![n] = st.keyWall]
       /\ memHlcLog' = [memHlcLog EXCEPT ![n] = st.keyLog]
       /\ memHlcNode' = [memHlcNode EXCEPT ![n] = st.keyNode]
       /\ walDirty' = [walDirty EXCEPT ![n] = TRUE]
       /\ UNCHANGED <<
            walDurableVal, walDurableTomb, walDurableHasHlc,
            walDurableHlcWall, walDurableHlcLog, walDurableHlcNode,
            inFlight,
            durableTombCommitted, durableTombWall, durableTombLog, durableTombNode,
            maxCommittedHasHlc, maxCommittedWall, maxCommittedLog,
            maxCommittedNode, maxCommittedVal, maxCommittedTomb
          >>

TraceLocalDelete(st) ==
    LET n == st.node
    IN /\ n \in Nodes
       /\ st.val = 0
       /\ st.tomb
       /\ st.hasHlc
       /\ st.walDirty
       /\ st.keyWall = st.clkWall
       /\ st.keyLog = st.clkLog
       /\ st.keyNode = n
       /\ st.clkWall >= physClock[n]
       /\ HlcGt(st.clkWall, st.clkLog, hlcWall[n], hlcLog[n])
       /\ physClock' = [physClock EXCEPT ![n] = IF st.clkWall > @ THEN st.clkWall ELSE @]
       /\ hlcWall' = [hlcWall EXCEPT ![n] = st.clkWall]
       /\ hlcLog' = [hlcLog EXCEPT ![n] = st.clkLog]
       /\ memVal' = [memVal EXCEPT ![n] = 0]
       /\ memTomb' = [memTomb EXCEPT ![n] = TRUE]
       /\ memHasHlc' = [memHasHlc EXCEPT ![n] = TRUE]
       /\ memHlcWall' = [memHlcWall EXCEPT ![n] = st.keyWall]
       /\ memHlcLog' = [memHlcLog EXCEPT ![n] = st.keyLog]
       /\ memHlcNode' = [memHlcNode EXCEPT ![n] = st.keyNode]
       /\ walDirty' = [walDirty EXCEPT ![n] = TRUE]
       /\ UNCHANGED <<
            walDurableVal, walDurableTomb, walDurableHasHlc,
            walDurableHlcWall, walDurableHlcLog, walDurableHlcNode,
            inFlight,
            durableTombCommitted, durableTombWall, durableTombLog, durableTombNode,
            maxCommittedHasHlc, maxCommittedWall, maxCommittedLog,
            maxCommittedNode, maxCommittedVal, maxCommittedTomb
          >>

TraceFlushWal(st) ==
    LET n == st.node
    IN /\ n \in Nodes
       /\ ~st.walDirty
       /\ HlcGeq(st.clkWall, st.clkLog, hlcWall[n], hlcLog[n])
       /\ FlushWal(n)
       /\ walDurableVal'[n] = st.val
       /\ walDurableTomb'[n] = st.tomb
       /\ walDurableHasHlc'[n] = st.hasHlc
       /\ walDurableHlcWall'[n] = st.keyWall
       /\ walDurableHlcLog'[n] = st.keyLog
       /\ walDurableHlcNode'[n] = st.keyNode

TraceCompactWal(st) ==
    LET n == st.node
    IN /\ n \in Nodes
       /\ ~st.walDirty
       /\ HlcGeq(st.clkWall, st.clkLog, hlcWall[n], hlcLog[n])
       /\ CompactWal(n)
       /\ walDurableVal'[n] = st.val
       /\ walDurableTomb'[n] = st.tomb
       /\ walDurableHasHlc'[n] = st.hasHlc
       /\ walDurableHlcWall'[n] = st.keyWall
       /\ walDurableHlcLog'[n] = st.keyLog
       /\ walDurableHlcNode'[n] = st.keyNode

TraceCrashAndRecover(st) ==
    LET n == st.node
    IN /\ n \in Nodes
       /\ ~st.walDirty
       /\ (walDirty[n] \/ walDurableHasHlc[n])
       /\ walDurableVal[n] = st.val
       /\ walDurableTomb[n] = st.tomb
       /\ walDurableHasHlc[n] = st.hasHlc
       /\ walDurableHlcWall[n] = st.keyWall
       /\ walDurableHlcLog[n] = st.keyLog
       /\ walDurableHlcNode[n] = st.keyNode
       /\ st.clkWall >= physClock[n]
       /\ (walDurableHasHlc[n] => HlcGt(st.clkWall, st.clkLog, walDurableHlcWall[n], walDurableHlcLog[n]))
       /\ physClock' = [physClock EXCEPT ![n] = IF st.clkWall > @ THEN st.clkWall ELSE @]
       /\ hlcWall' = [hlcWall EXCEPT ![n] = st.clkWall]
       /\ hlcLog' = [hlcLog EXCEPT ![n] = st.clkLog]
       /\ memVal' = [memVal EXCEPT ![n] = walDurableVal[n]]
       /\ memTomb' = [memTomb EXCEPT ![n] = walDurableTomb[n]]
       /\ memHasHlc' = [memHasHlc EXCEPT ![n] = walDurableHasHlc[n]]
       /\ memHlcWall' = [memHlcWall EXCEPT ![n] = walDurableHlcWall[n]]
       /\ memHlcLog' = [memHlcLog EXCEPT ![n] = walDurableHlcLog[n]]
       /\ memHlcNode' = [memHlcNode EXCEPT ![n] = walDurableHlcNode[n]]
       /\ walDirty' = [walDirty EXCEPT ![n] = FALSE]
       /\ UNCHANGED <<
            walDurableVal, walDurableTomb, walDurableHasHlc,
            walDurableHlcWall, walDurableHlcLog, walDurableHlcNode,
            inFlight,
            durableTombCommitted, durableTombWall, durableTombLog, durableTombNode,
            maxCommittedHasHlc, maxCommittedWall, maxCommittedLog,
            maxCommittedNode, maxCommittedVal, maxCommittedTomb
          >>

TraceSendSync(st) ==
    LET src == st.src
        dst == st.dst
    IN /\ src \in Nodes
       /\ dst \in Nodes
       /\ SendSync(src, dst)
       /\ memVal[src] = st.val
       /\ memTomb[src] = st.tomb
       /\ memHlcWall[src] = st.msgWall
       /\ memHlcLog[src] = st.msgLog
       /\ memHlcNode[src] = st.msgNode

TraceRecvSync(st) ==
    LET dst == st.dst
        msg == [dst |-> dst,
                val |-> st.msgVal,
                tomb |-> st.msgTomb,
                wall |-> st.msgWall,
                log |-> st.msgLog,
                node |-> st.msgNode]
        shouldApply ==
            (~memHasHlc[dst]) \/
            TsGt(msg.wall, msg.log, msg.node,
                 memHlcWall[dst], memHlcLog[dst], memHlcNode[dst])
    IN /\ dst \in Nodes
       /\ msg \in inFlight
       /\ st.applied = shouldApply
       /\ st.clkWall >= physClock[dst]
       /\ HlcGt(st.clkWall, st.clkLog, hlcWall[dst], hlcLog[dst])
       /\ HlcGt(st.clkWall, st.clkLog, msg.wall, msg.log)
       /\ physClock' = [physClock EXCEPT ![dst] = IF st.clkWall > @ THEN st.clkWall ELSE @]
       /\ hlcWall' = [hlcWall EXCEPT ![dst] = st.clkWall]
       /\ hlcLog' = [hlcLog EXCEPT ![dst] = st.clkLog]
       /\ memVal' = [memVal EXCEPT ![dst] = IF shouldApply THEN msg.val ELSE @]
       /\ memTomb' = [memTomb EXCEPT ![dst] = IF shouldApply THEN msg.tomb ELSE @]
       /\ memHasHlc' = [memHasHlc EXCEPT ![dst] = IF shouldApply THEN TRUE ELSE @]
       /\ memHlcWall' = [memHlcWall EXCEPT ![dst] = IF shouldApply THEN msg.wall ELSE @]
       /\ memHlcLog' = [memHlcLog EXCEPT ![dst] = IF shouldApply THEN msg.log ELSE @]
       /\ memHlcNode' = [memHlcNode EXCEPT ![dst] = IF shouldApply THEN msg.node ELSE @]
       /\ walDirty' = [walDirty EXCEPT ![dst] = IF shouldApply THEN TRUE ELSE @]
       /\ inFlight' = inFlight \ {msg}
       /\ memVal'[dst] = st.val
       /\ memTomb'[dst] = st.tomb
       /\ memHasHlc'[dst] = st.hasHlc
       /\ memHlcWall'[dst] = st.keyWall
       /\ memHlcLog'[dst] = st.keyLog
       /\ memHlcNode'[dst] = st.keyNode
       /\ walDirty'[dst] = st.walDirty
       /\ UNCHANGED <<
            walDurableVal, walDurableTomb, walDurableHasHlc,
            walDurableHlcWall, walDurableHlcLog, walDurableHlcNode,
            durableTombCommitted, durableTombWall, durableTombLog, durableTombNode,
            maxCommittedHasHlc, maxCommittedWall, maxCommittedLog,
            maxCommittedNode, maxCommittedVal, maxCommittedTomb
          >>

TraceStepMatches(specularStep) ==
    \/ (specularStep.action = "LocalPut" /\ TraceLocalPut(specularStep.state))
    \/ (specularStep.action = "LocalDelete" /\ TraceLocalDelete(specularStep.state))
    \/ (specularStep.action = "FlushWal" /\ TraceFlushWal(specularStep.state))
    \/ (specularStep.action = "CompactWal" /\ TraceCompactWal(specularStep.state))
    \/ (specularStep.action = "CrashAndRecover" /\ TraceCrashAndRecover(specularStep.state))
    \/ (specularStep.action = "SendSync" /\ TraceSendSync(specularStep.state))
    \/ (specularStep.action = "RecvSync" /\ TraceRecvSync(specularStep.state))

TraceNext ==
    \/ /\ specularPc < Len(Trace)
       /\ specularPc' = specularPc + 1
       /\ TraceStepMatches(Trace[specularPc + 1])
    \/ /\ specularPc = Len(Trace)
       /\ UNCHANGED <<specularPc, vars>>

TraceSpec == TraceInit /\ [][TraceNext]_<<specularPc, vars>>

====
