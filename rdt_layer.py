from segment import Segment


# #################################################################################################################### #
# RDTLayer                                                                                                             #
#                                                                                                                      #
# Description:                                                                                                         #
# The reliable data transfer (RDT) layer is used as a communication layer to resolve issues over an unreliable         #
# channel.                                                                                                             #
#                                                                                                                      #
#                                                                                                                      #
# Notes:                                                                                                               #
# This file is meant to be changed.                                                                                    #
#                                                                                                                      #
#                                                                                                                      #
# #################################################################################################################### #


class RDTLayer(object):
    # ################################################################################################################ #
    # Class Scope Variables                                                                                            #
    # ################################################################################################################ #
    DATA_LENGTH = 4 # in characters                     # The length of the string data that will be sent per packet...
    FLOW_CONTROL_WIN_SIZE = 15
    sendChannel = None
    receiveChannel = None
    dataToSend = ''
    currentIteration = 0                                # Use this for segment 'timeouts'
    # Add items as needed

    TIMEOUT_ITERATIONS = 8

    # ################################################################################################################ #
    def __init__(self):
        self.sendChannel = None
        self.receiveChannel = None
        self.dataToSend = ''
        self.currentIteration = 0

        # Sender state
        self.sendBase = 0
        self.nextSeqNum = 0
        self.unacked = {}

        # Receiver state
        self.expectedSeq = 0
        self.receiveBuffer = {}
        self.dataReceived = ""

        self.countSegmentTimeouts = 0

    # ################################################################################################################ #
    def setSendChannel(self, channel):
        self.sendChannel = channel

    # ################################################################################################################ #
    def setReceiveChannel(self, channel):
        self.receiveChannel = channel

    # ################################################################################################################ #
    def setDataToSend(self,data):
        self.dataToSend = data

    # ################################################################################################################ #
    def getDataReceived(self):
        # ############################################################################################################ #
        # Identify the data that has been received...

        return self.dataReceived

    # ################################################################################################################ #
    def processData(self):
        self.currentIteration += 1
        self.processSend()
        self.processReceiveAndSendRespond()

    # ################################################################################################################ #
    # processSend()
    # ################################################################################################################ #
    def processSend(self):
        segmentSend = Segment()

        # ############################################################################################################ #
        

        if self.dataToSend == "":
            return

        # ---------- TIMEOUT CHECK ----------
        if self.unacked:
            oldest = min(self.unacked.keys())
            seg = self.unacked[oldest]

            if self.currentIteration - seg.getStartIteration() >= self.TIMEOUT_ITERATIONS:
                self.countSegmentTimeouts += 1

                for seq in sorted(self.unacked.keys()):
                    resend = self.unacked[seq]
                    resend.setStartIteration(self.currentIteration)

                    print("Retransmitting segment:", resend.to_string())
                    self.sendChannel.send(resend)

        # ---------- PIPELINING ----------
        while (
            self.nextSeqNum < len(self.dataToSend)
            and (self.nextSeqNum - self.sendBase) < RDTLayer.FLOW_CONTROL_WIN_SIZE
        ):

            data = self.dataToSend[
                self.nextSeqNum:self.nextSeqNum + RDTLayer.DATA_LENGTH
            ]

            seqnum = str(self.nextSeqNum)

            segmentSend = Segment()
            segmentSend.setData(seqnum, data)
            segmentSend.setStartIteration(self.currentIteration)

            self.unacked[self.nextSeqNum] = segmentSend

            # ############################################################################################################ #
            # Display sending segment
            print("Sending segment: ", segmentSend.to_string())
            
            # Use the unreliable sendChannel to send the segment
            self.sendChannel.send(segmentSend)
            
            self.nextSeqNum += len(data)

    # ################################################################################################################ #
    # processReceive()
    # ################################################################################################################ #
    def processReceiveAndSendRespond(self):
        segmentAck = Segment()

        listIncomingSegments = self.receiveChannel.receive()

        # ############################################################################################################ #
        # What segments have been received?
        #    Incoming segments from the unreliable channel are checked for corruption and classified as data or ACK segments

        # How will you get them back in order?
        #    Data segments are stored in a buffer using their sequence number and delivered only when the next expected sequence arrives

        # This is where a majority of your logic will be implemented

        receivedData = False

        for seg in listIncomingSegments:

            if not seg.checkChecksum():
                continue

            # ---------- ACK RECEIVED (CLIENT) ----------
            if seg.acknum != -1:
                ack = int(seg.acknum)

                if ack > self.sendBase:
                    self.sendBase = ack

                    removeList = []
                    for seq in self.unacked:
                        if seq < ack:
                            removeList.append(seq)

                    for seq in removeList:
                        del self.unacked[seq]

            # ---------- DATA RECEIVED (SERVER) ----------
            elif seg.seqnum != -1:
                receivedData = True
                seq = int(seg.seqnum)

                if seq not in self.receiveBuffer:
                    self.receiveBuffer[seq] = seg.payload

        # ############################################################################################################ #
        # How do you respond to what you have received?
        #    After processing valid data, a cumulative acknowledgment is sent indicating the next expected sequence number

        # How can you tell data segments apart from ack segemnts?
        #    ACK segments contain an ack number while data segments contain a sequence number and payload

        # Somewhere in here you will be setting the contents of the ack segments to send.
        # The goal is to employ cumulative ack, just like TCP does...

        if receivedData:
            while self.expectedSeq in self.receiveBuffer:
                payload = self.receiveBuffer.pop(self.expectedSeq)
                self.dataReceived += payload
                self.expectedSeq += len(payload)

        acknum = str(self.expectedSeq)

        # ############################################################################################################ #
        # Display response segment
        segmentAck.setAck(acknum)
        print("Sending ack: ", segmentAck.to_string())

        self.sendChannel.send(segmentAck)