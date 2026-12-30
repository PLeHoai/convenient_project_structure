package com.convpack.app_construct.news.usecase;

import com.convpack.app_construct.news.controller.dto.CreateMyNewReq;
import com.convpack.app_construct.news.repo.MyNewRepo;
import com.convpack.app_construct.news.repo.model.MyNew;
import com.convpack.app_construct.news.service.MyNewService;
import com.convpack.user.CvpUserInfo;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import java.time.OffsetDateTime;

@Slf4j
@Service
class UcCreateMyNewByUserImpl implements UcCreateMyNewByUser
{
    private final MyNewRepo myNewRepo;
    private final MyNewService myNewService;

    @Autowired
    public UcCreateMyNewByUserImpl(
            MyNewRepo myNewRepo,
            MyNewService myNewService
    )
    {
        this.myNewRepo = myNewRepo;
        this.myNewService = myNewService;
    }

    @Override
    public MyNew create(CreateMyNewReq req, CvpUserInfo userInfo, OffsetDateTime reqTime) {
        return null;
    }
}
